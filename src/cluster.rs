//! Loopback multi-process host for the same Raft state transitions used by the simulator.
//! Only the leader serves requests. Both a fresh snapshot and a commit need a majority.
use crate::cluster_log::Log;
use crate::raft::{HardState, Message, Node, Role, Rpc, Voters};
use crate::storage::{Deltas, Run, merge_rows};
use crate::{Database, Error};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    io::{self, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::Path,
    sync::{Arc, mpsc},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Change {
    epoch: u64,
    run: String,
    #[serde(default)]
    snapshot_isolation: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    observations: Option<String>,
}
type Reply = mpsc::SyncSender<Result<(u64, Database), Error>>;
struct ReadRound {
    term: u64,
    voters: Voters,
    acknowledged: Vec<bool>,
    deadline: Instant,
    snapshot: (u64, Database),
    replies: Vec<Reply>,
}
enum Event {
    Network(Message<Change>),
    Client(Option<Change>, Reply),
}

#[derive(Clone)]
pub(crate) struct Endpoint(mpsc::SyncSender<Event>);
const LIMIT: usize = 32 * 1024 * 1024;
impl Endpoint {
    fn request(&self, change: Option<Change>) -> Result<(u64, Database), Error> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.0
            .try_send(Event::Client(change, tx))
            .map_err(|_| Error::Unavailable)?;
        rx.recv_timeout(Duration::from_secs(15))
            .map_err(|_| Error::Uncertain)?
    }
    pub fn snapshot(&self) -> Result<(u64, Database), Error> {
        self.request(None)
    }
    pub fn publish(
        &self,
        epoch: u64,
        run: String,
        snapshot_isolation: bool,
        trace: Option<crate::transaction::Observations>,
    ) -> Result<(), Error> {
        let observations = trace
            .map(|o| serde_json::to_string(&o))
            .transpose()
            .map_err(|e| Error::Storage(e.to_string()))?;
        // Leave room for JSON escaping and a full AppendEntries batch.
        if run.len() + observations.as_ref().map_or(0, String::len) > LIMIT / 64 {
            return Err(Error::Unsupported(
                "replicated transaction exceeds transport limit".into(),
            ));
        }
        self.request(Some(Change {
            epoch,
            run,
            snapshot_isolation,
            observations,
        }))
        .map(|_| ())
    }

    pub fn start(dir: &Path, id: usize, ports: Vec<u16>) -> io::Result<Self> {
        if !matches!(ports.len(), 3 | 5)
            || id >= ports.len()
            || ports.contains(&0)
            || ports
                .iter()
                .enumerate()
                .any(|(i, p)| ports[..i].contains(p))
        {
            return Err(io::Error::other(
                "supply three or five distinct peer ports and a valid node index",
            ));
        }
        let (store, hard) = Log::open(dir, id, &ports)?;
        let listener = TcpListener::bind(("127.0.0.1", ports[id]))?;
        let (tx, rx) = mpsc::sync_channel(256);
        let inbound = tx.clone();
        let membership = ports.clone();
        thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                let inbound = inbound.clone();
                let membership = membership.clone();
                thread::spawn(move || {
                    while let Ok(m) = read_message(&mut stream, &membership) {
                        if inbound.send(Event::Network(m)).is_err() {
                            break;
                        }
                    }
                });
            }
        });
        thread::spawn(move || {
            if let Err(e) = serve(id, ports, hard, store, rx) {
                eprintln!("Raft storage stopped: {e}");
            }
        });
        Ok(Self(tx))
    }
}
fn read_message(s: &mut TcpStream, members: &[u16]) -> io::Result<Message<Change>> {
    s.set_read_timeout(Some(Duration::from_secs(4)))?;
    decode_message(s, members)
}

const SNAPSHOT_STREAM: u32 = u32::MAX;
const CHUNK: usize = 64 * 1024;

#[derive(Serialize, Deserialize)]
struct SnapshotHeader {
    ports: Vec<u16>,
    from: usize,
    to: usize,
    term: u64,
    index: usize,
    last_term: u64,
    voters: Option<Voters>,
    bytes: u64,
    digest: [u8; 16],
}

fn decode_message(s: &mut impl Read, members: &[u16]) -> io::Result<Message<Change>> {
    let mut size = [0; 4];
    s.read_exact(&mut size)?;
    if u32::from_be_bytes(size) == SNAPSHOT_STREAM {
        s.read_exact(&mut size)?;
        let header_len = u32::from_be_bytes(size) as usize;
        if header_len > CHUNK {
            return Err(io::Error::other("oversized snapshot header"));
        }
        let mut header = vec![0; header_len];
        s.read_exact(&mut header)?;
        let header: SnapshotHeader = serde_json::from_slice(&header)?;
        if header.ports != members || header.from >= members.len() || header.to >= members.len() {
            return Err(io::Error::other("wrong snapshot cluster or peer"));
        }
        let len = header.bytes;
        let mut state = Vec::new();
        while (state.len() as u64) < len {
            s.read_exact(&mut size)?;
            let n = u32::from_be_bytes(size) as usize;
            if n == 0 || n > CHUNK || n as u64 > len - state.len() as u64 {
                return Err(io::Error::other("invalid snapshot chunk"));
            }
            let start = state.len();
            state.try_reserve(n).map_err(io::Error::other)?;
            state.resize(start + n, 0);
            s.read_exact(&mut state[start..])?;
        }
        if md5::compute(&state).0 != header.digest {
            return Err(io::Error::other("snapshot checksum mismatch"));
        }
        let state = String::from_utf8(state).map_err(io::Error::other)?;
        return Ok(Message {
            from: header.from,
            to: header.to,
            term: header.term,
            rpc: Rpc::InstallSnapshot(Arc::new(crate::raft::Snapshot {
                index: header.index,
                term: header.last_term,
                voters: header.voters,
                state,
            })),
        });
    }
    let len = u32::from_be_bytes(size) as usize;
    if len > LIMIT {
        return Err(io::Error::other("peer message too large"));
    }
    let mut data = vec![0; len];
    s.read_exact(&mut data)?;
    let (ports, m): (Vec<u16>, Message<Change>) = serde_json::from_slice(&data)?;
    if ports != members {
        return Err(io::Error::other("wrong cluster"));
    }
    Ok(m)
}
fn deliver(ports: &[u16], m: &Message<Change>, link: &mut Option<TcpStream>) -> io::Result<()> {
    if link.is_none() {
        let addr = SocketAddr::from(([127, 0, 0, 1], ports[m.to]));
        let s = TcpStream::connect_timeout(&addr, Duration::from_millis(60))?;
        s.set_nodelay(true)?;
        s.set_write_timeout(Some(Duration::from_millis(200)))?;
        *link = Some(s);
    }
    encode_message(link.as_mut().unwrap(), ports, m)
}
fn encode_message(s: &mut impl Write, ports: &[u16], m: &Message<Change>) -> io::Result<()> {
    if let Rpc::InstallSnapshot(snapshot) = &m.rpc {
        let state = snapshot.state.as_bytes();
        let header = serde_json::to_vec(&SnapshotHeader {
            ports: ports.to_vec(),
            from: m.from,
            to: m.to,
            term: m.term,
            index: snapshot.index,
            last_term: snapshot.term,
            voters: snapshot.voters.clone(),
            bytes: state.len() as u64,
            digest: md5::compute(state).0,
        })?;
        s.write_all(&SNAPSHOT_STREAM.to_be_bytes())?;
        s.write_all(&(header.len() as u32).to_be_bytes())?;
        s.write_all(&header)?;
        for chunk in state.chunks(CHUNK) {
            s.write_all(&(chunk.len() as u32).to_be_bytes())?;
            s.write_all(chunk)?;
        }
        return Ok(());
    }
    let data = serde_json::to_vec(&(ports, m))?;
    if data.len() > LIMIT {
        return Err(io::Error::other("peer message too large"));
    }
    s.write_all(&(data.len() as u32).to_be_bytes())?;
    s.write_all(&data)
}
fn serve(
    id: usize,
    ports: Vec<u16>,
    hard: HardState<Change>,
    mut disk: Log<Change>,
    events: mpsc::Receiver<Event>,
) -> io::Result<()> {
    // Each peer owns a bounded writer queue. An unreachable peer cannot delay another peer's ballots or acknowledgements.
    let links: Vec<_> = (0..ports.len())
        .map(|_| {
            let (tx, rx) = mpsc::sync_channel::<Message<Change>>(16);
            let ports = ports.clone();
            thread::spawn(move || {
                let mut link = None;
                while let Ok(m) = rx.recv() {
                    if deliver(&ports, &m, &mut link).is_err() {
                        link = None;
                    }
                }
            });
            tx
        })
        .collect();
    let mut node = Node::new(id, ports.len(), hard);
    let mut random = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
        ^ id as u64;
    let mut election = || {
        random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
        Duration::from_millis(2500 + (random >> 32) % 4500)
    };
    let mut deadline = Instant::now() + election();
    let mut heartbeat = Instant::now();
    let mut db = Database::default();
    let (mut applied, mut epoch) = (0, 0);
    let mut schema_versions = BTreeMap::<String, u64>::new();
    let mut pending = BTreeMap::<usize, (u64, Reply)>::new();
    let mut reads = BTreeMap::<u64, ReadRound>::new();
    let mut context = 0u64;
    let log_reads = std::env::var_os("SQLDB_LOG_READ_BARRIERS").is_some();
    let mut deferred = VecDeque::new();
    loop {
        let now = Instant::now();
        reads.retain(|_, round| {
            let valid = node.role == Role::Leader
                && node.hard.term == round.term
                && node.voters == round.voters
                && now < round.deadline;
            if !valid {
                for reply in round.replies.drain(..) {
                    let _ = reply.send(Err(Error::Uncertain));
                }
            }
            valid
        });
        let messages = if node.role == Role::Leader && now >= heartbeat {
            heartbeat = now + Duration::from_millis(200);
            node.broadcast()
        } else if node.role != Role::Leader && now >= deadline {
            node.elect()
        } else {
            match deferred
                .pop_front()
                .map(Ok)
                .unwrap_or_else(|| events.recv_timeout(Duration::from_millis(10)))
            {
                Ok(Event::Network(m)) => {
                    if let Rpc::ReadAck(id) = &m.rpc
                        && m.to == node.id
                        && m.from != node.id
                        && m.from < ports.len()
                        && let Some(round) = reads.get_mut(id)
                        && m.term == round.term
                    {
                        round.acknowledged[m.from] = true;
                        if round.voters.quorum(|peer| round.acknowledged[peer]) {
                            let round = reads.remove(id).unwrap();
                            for reply in round.replies {
                                let _ = reply.send(Ok(round.snapshot.clone()));
                            }
                        }
                    }
                    node.receive(m)
                }
                Ok(Event::Client(change, reply)) => {
                    if node.role != Role::Leader {
                        let _ = reply.send(Err(Error::Unavailable));
                        continue;
                    }
                    let group_writes = change.is_some();
                    let mut clients = vec![(change, reply)];
                    let close = Instant::now() + Duration::from_millis(3);
                    while clients.len() < 16 && deferred.len() < 64 {
                        let remaining = close.saturating_duration_since(Instant::now());
                        let event = if group_writes && !remaining.is_zero() {
                            events.recv_timeout(remaining).ok()
                        } else {
                            events.try_recv().ok()
                        };
                        match event {
                            Some(Event::Client(change, reply)) => clients.push((change, reply)),
                            Some(event) => deferred.push_back(event),
                            None => break,
                        }
                    }
                    let first = node.hard.last() + 1;
                    let mut requests = Vec::new();
                    let mut replies = Vec::new();
                    for (change, reply) in clients {
                        if change.is_none() && !log_reads && node.ready_to_read() {
                            replies.push(reply);
                        } else {
                            pending.insert(first + requests.len(), (node.hard.term, reply));
                            requests.push(change);
                        }
                    }
                    let mut messages = Vec::new();
                    if !replies.is_empty() {
                        // Only calls already received may share this quorum confirmation.
                        context = context.checked_add(1).expect("read context exhausted");
                        let mut acknowledged = vec![false; ports.len()];
                        acknowledged[id] = true;
                        reads.insert(
                            context,
                            ReadRound {
                                term: node.hard.term,
                                voters: node.voters.clone(),
                                acknowledged,
                                deadline: now + Duration::from_secs(15),
                                snapshot: (epoch, db.clone()),
                                replies,
                            },
                        );
                        messages.extend(node.read_probes(context));
                    }
                    if !requests.is_empty() {
                        // The leader already persisted its term and vote. Followers can
                        // flush this suffix concurrently. Their acks stay in the queue
                        // until our own sync and readback succeed below.
                        for append in node.propose_batch(requests) {
                            let _ = links[append.to].try_send(append);
                        }
                    }
                    messages
                }
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
            }
        };
        if node.dirty {
            disk.persist(id, &ports, &node.hard)?;
            node.dirty = false;
        }
        if node.reset_timer {
            deadline = Instant::now() + election();
            node.reset_timer = false;
        }
        if node.role != Role::Leader {
            for (_, (_, reply)) in std::mem::take(&mut pending) {
                let _ = reply.send(Err(Error::Uncertain));
            }
        }
        if applied < node.hard.base() {
            let snapshot = node.hard.snapshot.as_ref().unwrap();
            (epoch, schema_versions, db.tables) = serde_json::from_str(&snapshot.state)?;
            for table in db.tables.values_mut() {
                Arc::make_mut(table)
                    .rebuild()
                    .map_err(|e| io::Error::other(format!("invalid snapshot: {e:?}")))?;
            }
            applied = snapshot.index;
        }
        while applied < node.commit {
            let e = node.hard.entry(applied + 1).unwrap();
            applied += 1;
            let mut conflict = false;
            if let Some(change) = &e.request {
                let stale = change.epoch != epoch;
                let row_run = change.run.starts_with('[');
                let run = if stale
                    && !(row_run && (change.snapshot_isolation || change.observations.is_some()))
                {
                    None
                } else if row_run {
                    let (format, deltas): (String, Deltas) = serde_json::from_str(&change.run)?;
                    if format != "rows-v1" {
                        return Err(io::Error::other("unknown replicated row format"));
                    }
                    if stale
                        && deltas
                            .keys()
                            .any(|n| schema_versions.get(n).is_some_and(|e| *e > change.epoch))
                    {
                        None
                    } else {
                        match merge_rows(&db, &deltas) {
                            Ok(mut run) if stale && !change.snapshot_isolation => {
                                let trace =
                                    serde_json::from_str(change.observations.as_ref().unwrap())?;
                                match crate::transaction::certify(db.clone(), &trace) {
                                    Ok(replay) => {
                                        for (name, table) in &mut run {
                                            *table = Some(replay.tables[name].clone());
                                        }
                                        Some(run)
                                    }
                                    Err(_) => None,
                                }
                            }
                            Ok(run) => Some(run),
                            Err(_) if stale => None,
                            Err(e) => {
                                return Err(io::Error::other(format!(
                                    "invalid replicated row version: {e:?}"
                                )));
                            }
                        }
                    }
                } else {
                    let mut run: Run = serde_json::from_str(&change.run)?;
                    for t in run.values_mut().flatten() {
                        Arc::make_mut(t).rebuild().map_err(|e| {
                            io::Error::other(format!("invalid replicated table: {e:?}"))
                        })?;
                    }
                    Some(run)
                };
                if let Some(run) = run {
                    epoch = applied as u64;
                    for (name, t) in run {
                        if !row_run {
                            schema_versions.insert(name.clone(), epoch);
                        }
                        if let Some(t) = t {
                            db.tables.insert(name, t);
                        } else {
                            db.tables.remove(&name);
                        }
                    }
                } else {
                    conflict = true;
                }
            }
            if let Some((term, reply)) = pending.remove(&applied) {
                let result = if term != e.term {
                    Err(Error::Uncertain)
                } else if conflict {
                    Err(Error::Conflict)
                } else {
                    Ok((epoch, db.clone()))
                };
                let _ = reply.send(result);
            }
        }
        if applied >= node.hard.base() + 128 {
            let state = serde_json::to_string(&(epoch, &schema_versions, &db.tables))?;
            node.compact(applied, state);
            disk.persist(id, &ports, &node.hard)?;
            node.dirty = false;
        }
        for m in messages {
            let _ = links[m.to].try_send(m);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn snapshot_chunks_are_atomic_across_truncation_and_corruption() {
        let ports = [100, 101, 102];
        let state = "row π".repeat(LIMIT / 32);
        assert!(state.len() > LIMIT / 8);
        let snap = Arc::new(crate::raft::Snapshot {
            index: 200,
            term: 1,
            state,
            voters: None,
        });
        let message = Message {
            from: 0,
            to: 2,
            term: 3,
            rpc: Rpc::InstallSnapshot(snap.clone()),
        };
        let mut wire = Vec::new();
        encode_message(&mut wire, &ports, &message).unwrap();
        for end in [3, CHUNK, wire.len() - 1] {
            assert!(decode_message(&mut &wire[..end], &ports).is_err());
        }
        let Rpc::InstallSnapshot(received) =
            decode_message(&mut wire.as_slice(), &ports).unwrap().rpc
        else {
            panic!()
        };
        assert_eq!(snap, received);
        *wire.last_mut().unwrap() ^= 1;
        assert!(decode_message(&mut wire.as_slice(), &ports).is_err());
    }
}
