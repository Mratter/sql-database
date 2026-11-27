//! Deterministic transport, disks, schedulers and SQL replicas for the Raft campaign.
use crate::raft::{Entry, HardState, Message, Node, Request, Role};
use crate::{Engine, Value};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};

struct Rng(u64);
impl Rng {
    fn next(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

// Two checksummed slots. The active generation stays intact during the next write.
#[derive(Default)]
struct Disk {
    slots: [Vec<u8>; 2],
}
impl Disk {
    fn read(&self) -> (u64, HardState) {
        self.slots
            .iter()
            .filter_map(|slot| {
                if slot.len() < 24 || md5::compute(&slot[16..]).0 != slot[..16] {
                    return None;
                }
                let generation = u64::from_le_bytes(slot[16..24].try_into().unwrap());
                Some((
                    generation,
                    serde_json::from_slice(&slot[24..]).expect("valid durable hard state"),
                ))
            })
            .max_by_key(|s| s.0)
            .unwrap_or_default()
    }
    fn persist(&mut self, state: &HardState, generation: u64, fault: u64) -> bool {
        let mut bytes = vec![0; 16];
        bytes.extend_from_slice(&generation.to_le_bytes());
        serde_json::to_writer(&mut bytes, state).unwrap();
        let digest = md5::compute(&bytes[16..]);
        bytes[..16].copy_from_slice(&digest.0);
        match fault {
            1 => return false, // failed fsync, volatile data lost on crash
            2 => bytes.truncate(bytes.len() / 2),
            3 => {
                let last = bytes.len() - 1;
                bytes[last] ^= 1;
            }
            _ => (),
        }
        let slot = &mut self.slots[(generation % 2) as usize];
        *slot = bytes;
        slot.len() >= 24 && md5::compute(&slot[16..]).0 == slot[..16]
    }
}

struct Replica {
    node: Node,
    disk: Disk,
    generation: u64,
    clock: u64,
    deadline: u64,
    speed: u64,
    restart: Option<u64>,
    applied: usize,
    db: Engine,
    replies: BTreeMap<u64, Vec<i64>>,
}
impl Replica {
    fn apply(&mut self, request: &Request) -> Vec<i64> {
        if let Some(reply) = self.replies.get(&request.id) {
            return reply.clone();
        }
        let mut s = self.db.session();
        s.execute("begin").unwrap();
        let mut response = Vec::new();
        for sql in &request.sql {
            if let Some(result) = s.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}")) {
                match result.rows.as_slice() {
                    [row] if row.len() == 1 => match row[0] {
                        Value::Integer(n) => response.push(n),
                        _ => panic!("expected integer"),
                    },
                    _ => panic!("expected one register value"),
                }
            }
        }
        s.execute("commit").unwrap();
        self.replies.insert(request.id, response.clone());
        response
    }
}

#[derive(Serialize, Clone)]
pub struct Operation {
    pub client: usize,
    pub id: u64,
    pub call: u64,
    pub ret: u64,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub transaction: Vec<MicroOp>,
    pub write: Option<i64>,
    pub output: Option<i64>,
}
#[derive(Clone, Serialize)]
pub struct MicroOp {
    pub key: usize,
    pub write: Option<i64>,
    pub read: Option<i64>,
}

#[derive(Clone, Copy, PartialEq)]
pub enum Workload {
    Register,
    Orders,
    Transactions,
}

struct Pending {
    op: Operation,
    request: Request,
    last_sent: u64,
}
#[derive(Serialize)]
pub struct Report {
    pub seed: u64,
    pub nodes: usize,
    pub ticks: u64,
    pub faults: BTreeMap<String, u64>,
    pub operations: Vec<Operation>,
    pub compactions: usize,
    pub installations: usize,
    pub committed_configurations: usize,
}

struct Cluster {
    replicas: Vec<Replica>,
    network: BTreeMap<(u64, u64), Message>,
    sequence: u64,
    rng: Rng,
    time: u64,
    partition: Option<usize>,
    faults: BTreeMap<String, u64>,
    injecting: bool,
    compact: bool,
    checkpoints: BTreeMap<usize, String>,
    compactions: usize,
    installations: usize,
    leaders: BTreeMap<u64, usize>,
    committed: Vec<Entry>,
    pending: BTreeMap<u64, Pending>,
    done: Vec<Operation>,
}
impl Cluster {
    fn fault(&mut self, name: &str) {
        *self.faults.entry(name.into()).or_default() += 1;
    }
    fn enqueue(&mut self, m: Message) {
        if self.injecting && self.rng.next(12) == 0 {
            self.fault("message_loss");
            return;
        }
        let copies = if self.injecting && self.rng.next(19) == 0 {
            self.fault("duplication");
            2
        } else {
            1
        };
        for _ in 0..copies {
            let delay = if self.injecting {
                1 + self.rng.next(7)
            } else {
                1
            };
            if delay > 1 {
                self.fault("delay");
            }
            let at = self.time + delay;
            if self
                .network
                .last_key_value()
                .is_some_and(|((t, _), _)| *t > at)
            {
                self.fault("reordering");
            }
            self.sequence += 1;
            self.network.insert((at, self.sequence), m.clone());
        }
    }
    fn crash(&mut self, i: usize) {
        self.replicas[i].restart = Some(self.time + 2 + self.rng.next(12));
        self.fault("crash");
    }
    fn finish(&mut self, i: usize, msgs: Vec<Message>) {
        let r = &mut self.replicas[i];
        if r.node.dirty {
            let fault = if self.injecting && self.rng.next(100) == 0 {
                1 + self.rng.next(3)
            } else {
                0
            };
            if !r.disk.persist(&r.node.hard, r.generation + 1, fault) {
                self.fault(["", "failed_fsync", "torn_write", "corrupt_write"][fault as usize]);
                self.crash(i);
                return;
            }
            r.generation += 1;
            r.node.dirty = false;
        }
        if r.node.reset_timer {
            r.deadline = r.clock + 22 + self.rng.next(30);
            r.node.reset_timer = false;
        }
        if r.node.role == Role::Leader
            && let std::collections::btree_map::Entry::Vacant(e) =
                self.leaders.entry(r.node.hard.term)
        {
            for (index, entry) in self.committed.iter().enumerate().skip(r.node.hard.base()) {
                assert_eq!(
                    r.node.hard.entry(index + 1),
                    Some(entry),
                    "leader completeness"
                );
            }
            e.insert(i);
        }
        if r.node.role == Role::Leader {
            assert_eq!(self.leaders[&r.node.hard.term], i, "election safety");
        }
        if r.applied < r.node.hard.base() {
            let snapshot = r.node.hard.snapshot.as_ref().unwrap();
            assert_eq!(
                self.committed[snapshot.index - 1].term,
                snapshot.term,
                "snapshot boundary term"
            );
            assert_eq!(
                self.checkpoints[&snapshot.index], snapshot.state,
                "snapshot state machine safety"
            );
            let (data, replies): (String, BTreeMap<u64, Vec<i64>>) =
                serde_json::from_str(&snapshot.state).unwrap();
            r.db = Engine::from_snapshot(&data);
            r.replies = replies;
            r.applied = snapshot.index;
        }
        while r.applied < r.node.commit {
            let index = r.applied;
            let entry = r.node.hard.entry(index + 1).unwrap().clone();
            if let Some(prior) = self.committed.get(index) {
                assert_eq!(prior, &entry, "state machine safety");
            } else {
                assert_eq!(index, self.committed.len());
                self.committed.push(entry.clone());
            }
            r.applied += 1;
            if let Some(request) = entry.request {
                let reply = r.apply(&request);
                if r.node.role == Role::Leader
                    && let Some(mut pending) = self.pending.remove(&request.id)
                {
                    pending.op.ret = self.time;
                    if pending.op.transaction.is_empty() {
                        pending.op.output = reply.first().copied();
                    } else {
                        let mut reads = reply.into_iter();
                        for action in &mut pending.op.transaction {
                            if action.write.is_none() {
                                action.read = Some(reads.next().expect("missing SQL read"));
                            }
                        }
                        assert!(reads.next().is_none(), "unexpected SQL read");
                    }
                    self.done.push(pending.op);
                }
            }
        }
        if self.compact && r.applied >= r.node.hard.base() + 64 {
            let state = serde_json::to_string(&(r.db.snapshot_data(), &r.replies)).unwrap();
            let prior = self
                .checkpoints
                .entry(r.applied)
                .or_insert_with(|| state.clone());
            assert_eq!(prior, &state, "snapshot disagreement");
            r.node.compact(r.applied, state);
            self.compactions += 1;
        }
        // Compare retained suffixes. The discarded committed prefix is represented
        // by the checkpoint captured at that application index.
        let log = &self.replicas[i].node.hard;
        for peer in &self.replicas {
            if peer.restart.is_some() || peer.node.id == i {
                continue;
            }
            let other = &peer.node.hard;
            let mut prefix = true;
            for index in log.base().max(other.base()) + 1..=log.last().min(other.last()) {
                let (a, b) = (log.entry(index).unwrap(), other.entry(index).unwrap());
                prefix &= a == b;
                if a.term == b.term {
                    assert!(prefix, "log matching");
                }
            }
        }
        for m in msgs {
            self.enqueue(m);
        }
    }
    fn tick(&mut self) {
        self.time += 1;
        let now = self.time;
        let n = self.replicas.len();
        if self.injecting && now % 45 == 0 {
            self.partition = if self.partition.is_some() {
                None
            } else {
                self.fault("partition");
                Some(self.rng.next(n as u64) as usize)
            };
        }
        if self.injecting && now % 63 == 0 {
            let i = self.rng.next(n as u64) as usize;
            if self.replicas[i].restart.is_none() {
                self.crash(i);
            }
        }
        if self.injecting && now % 31 == 0 {
            let i = self.rng.next(n as u64) as usize;
            self.replicas[i].speed = 1 + self.rng.next(3);
            self.fault("clock_skew");
        }
        for i in 0..n {
            let r = &mut self.replicas[i];
            if let Some(restart) = r.restart {
                if now < restart {
                    continue;
                }
                let (generation, hard) = r.disk.read();
                r.node = Node::new(i, n, hard);
                r.generation = generation;
                r.applied = 0;
                r.db = Engine::default();
                r.replies.clear();
                r.restart = None;
                r.deadline = r.clock + 22 + self.rng.next(30);
                self.fault("restart");
            }
            let r = &mut self.replicas[i];
            r.clock += r.speed;
            let msgs = if r.node.role == Role::Leader {
                if now % 4 == 0 {
                    r.node.broadcast()
                } else {
                    continue;
                }
            } else if r.clock >= r.deadline {
                r.node.elect()
            } else {
                continue;
            };
            self.finish(i, msgs);
        }
        while self
            .network
            .first_key_value()
            .is_some_and(|((t, _), _)| *t <= now)
        {
            let (_, m) = self.network.pop_first().unwrap();
            if self.replicas[m.to].restart.is_some()
                || self.partition.is_some_and(|p| p == m.to || p == m.from)
                || (self.compact
                    && n == 5
                    && (32..152).contains(&self.done.len())
                    && (m.from == 4 || m.to == 4))
            {
                continue;
            }
            let i = m.to;
            let base = self.replicas[i].node.hard.base();
            let msgs = self.replicas[i].node.receive(m);
            let installed = self.replicas[i].node.hard.base() > base;
            self.finish(i, msgs);
            if installed && self.replicas[i].restart.is_none() {
                self.installations += 1;
            }
        }
        let leaders: Vec<_> = self
            .replicas
            .iter()
            .filter(|r| r.restart.is_none() && r.node.role == Role::Leader)
            .map(|r| r.node.id)
            .collect();
        if self.compact && n == 5 && self.done.len() >= 48 && now % 8 == 0 {
            let desired: Vec<_> = (0..if self.done.len() < 160 { 3 } else { 5 }).collect();
            for &i in &leaders {
                let msgs = self.replicas[i].node.reconfigure(desired.clone());
                if !msgs.is_empty() {
                    self.finish(i, msgs);
                }
            }
        }
        if !leaders.is_empty() {
            let ids: Vec<_> = self
                .pending
                .iter()
                .filter(|(_, p)| p.last_sent == 0 || now - p.last_sent >= 20)
                .map(|(id, _)| *id)
                .collect();
            for id in ids {
                let i = leaders[self.rng.next(leaders.len() as u64) as usize];
                if self.replicas[i].restart.is_some() {
                    continue;
                }
                let p = self.pending.get_mut(&id).unwrap();
                p.last_sent = now;
                let msgs = self.replicas[i].node.propose(Some(p.request.clone()));
                self.finish(i, msgs);
            }
        }
    }
    fn submit(&mut self, id: u64, client: usize, write: Option<i64>, sql: Vec<String>) {
        self.pending.insert(
            id,
            Pending {
                op: Operation {
                    client,
                    id,
                    call: self.time,
                    ret: 0,
                    write,
                    output: None,
                    transaction: Vec::new(),
                },
                request: Request { id, sql },
                last_sent: 0,
            },
        );
    }
}

pub fn run(seed: u64, n: usize, workload: Workload, target: u64) -> Report {
    let orders = workload == Workload::Orders;
    let transactions = workload == Workload::Transactions;
    let mut rng = Rng(seed.wrapping_add(1).wrapping_mul(0x9e3779b97f4a7c15));
    let replicas = (0..n)
        .map(|i| Replica {
            node: Node::new(i, n, HardState::default()),
            disk: Disk::default(),
            generation: 0,
            clock: 0,
            deadline: 20 + rng.next(30),
            speed: 1,
            restart: None,
            applied: 0,
            db: Engine::default(),
            replies: BTreeMap::new(),
        })
        .collect();
    let mut c = Cluster {
        replicas,
        rng,
        network: BTreeMap::new(),
        sequence: 0,
        time: 1,
        partition: None,
        faults: BTreeMap::new(),
        injecting: false,
        compact: transactions,
        checkpoints: BTreeMap::new(),
        compactions: 0,
        installations: 0,
        leaders: BTreeMap::new(),
        committed: vec![],
        pending: BTreeMap::new(),
        done: vec![],
    };
    let setup = if transactions {
        vec![
            "create table kv(k integer primary key, v integer)",
            "insert into kv values(0,0),(1,0),(2,0),(3,0),(4,0),(5,0),(6,0),(7,0)",
        ]
    } else if orders {
        vec![
            "create table stock(q integer)",
            "insert into stock values(100000)",
            "create table orders(id integer primary key, quantity integer)",
            "create table district(next_id integer)",
            "insert into district values(1)",
        ]
    } else {
        vec!["create table reg(v integer)", "insert into reg values(0)"]
    };
    c.submit(0, 0, None, setup.into_iter().map(str::to_owned).collect());
    while !c.pending.is_empty() {
        c.tick();
        assert!(c.time < 2000, "bootstrap liveness");
    }
    c.done.clear();
    c.injecting = true;
    let mut id = 1;
    while id <= target || !c.pending.is_empty() {
        if id <= target && c.pending.len() < 3 && c.time % 8 == 0 {
            let client = (0..3)
                .find(|i| c.pending.values().all(|p| p.op.client != *i))
                .unwrap();
            let write = if orders || c.rng.next(2) == 0 {
                Some(id as i64)
            } else {
                None
            };
            let mut actions = Vec::new();
            let sql = if transactions {
                let mut statements = Vec::new();
                let first = c.rng.next(8) as usize;
                let second = (first + 1 + c.rng.next(7) as usize) % 8;
                let keys = [first, second, first, second];
                for (step, key) in keys.into_iter().enumerate() {
                    let value = (c.rng.next(3) == 0).then_some((4 * id + step as u64) as i64);
                    statements.push(match value {
                        None => format!("select v from kv where k={key}"),
                        Some(v) => format!("update kv set v={v} where k={key}"),
                    });
                    actions.push(MicroOp {
                        key,
                        write: value,
                        read: None,
                    });
                }
                statements
            } else if orders {
                vec![
                    format!("insert into orders values({id},1)"),
                    "update stock set q=q-1".into(),
                    "update district set next_id=next_id+1".into(),
                ]
            } else if let Some(v) = write {
                vec![format!("update reg set v={v}")]
            } else {
                vec!["select v from reg".into()]
            };
            c.submit(id, client, if transactions { None } else { write }, sql);
            c.pending.get_mut(&id).unwrap().op.transaction = actions;
            id += 1;
        }
        if id > target || c.time > target * 80 {
            c.injecting = false;
            c.partition = None;
        }
        c.tick();
        assert!(
            c.time < target * 100 + 2000,
            "seed {seed} failed to make progress"
        );
    }
    c.injecting = false;
    c.partition = None;
    for _ in 0..200 {
        c.tick();
    }
    if c.replicas.iter().any(|r| r.applied != c.committed.len()) {
        for r in &c.replicas {
            eprintln!(
                "replica {} {:?}, term {}, base {}, last {}, commit {}, applied {}, voters {:?}",
                r.node.id,
                r.node.role,
                r.node.hard.term,
                r.node.hard.base(),
                r.node.hard.last(),
                r.node.commit,
                r.applied,
                r.node.voters
            );
        }
    }
    for r in &c.replicas {
        assert_eq!(
            r.applied,
            c.committed.len(),
            "healed replica did not catch up"
        );
        let query = if transactions {
            "select k,v from kv order by k"
        } else if orders {
            "select (select count(*) from orders), (select q from stock), (select next_id from district)"
        } else {
            "select v from reg"
        };
        let rows = r.db.session().execute(query).unwrap().unwrap().rows;
        if orders {
            assert_eq!(
                rows[0],
                vec![
                    Value::Integer(target as i64),
                    Value::Integer(100000 - target as i64),
                    Value::Integer(1 + target as i64)
                ]
            );
        } else {
            assert_eq!(
                rows,
                c.replicas[0]
                    .db
                    .session()
                    .execute(query)
                    .unwrap()
                    .unwrap()
                    .rows
            );
        }
    }
    if workload == Workload::Register {
        // First committed occurrence is the linearization point; retries reuse its result.
        let mut positions = HashMap::new();
        let mut last = 0;
        let history: HashMap<_, _> = c.done.iter().map(|op| (op.id, op)).collect();
        for (pos, e) in c.committed.iter().enumerate() {
            if let Some(req) = &e.request
                && req.id != 0
                && let std::collections::hash_map::Entry::Vacant(entry) = positions.entry(req.id)
            {
                entry.insert(pos);
                let op = history[&req.id];
                if let Some(v) = op.write {
                    last = v;
                } else {
                    assert_eq!(op.output, Some(last), "read disagrees with committed order");
                }
            }
        }
        for op in &c.done {
            for earlier in c.done.iter().take_while(|p| p.ret <= op.call) {
                assert!(
                    positions[&earlier.id] < positions[&op.id],
                    "committed order contradicts real time"
                );
            }
        }
    }
    Report {
        seed,
        nodes: n,
        ticks: c.time,
        faults: c.faults,
        committed_configurations: c.committed.iter().filter(|e| e.voters.is_some()).count(),
        operations: c.done,
        compactions: c.compactions,
        installations: c.installations,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn compacted_follower_seed_515() {
        super::run(515, 5, super::Workload::Transactions, 256);
    }

    #[test]
    fn short_follower_catches_up_after_healing() {
        assert_eq!(
            super::run(0, 3, super::Workload::Register, 96)
                .operations
                .len(),
            96
        );
    }
}
