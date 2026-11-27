//! Loopback multi-process host for the same Raft state transitions used by the simulator.
//! Only the leader serves requests. Both a fresh snapshot and a commit need a majority.
use crate::cluster_log::Log;
use crate::raft::{HardState, Message, Node, Role};
use crate::storage::{Deltas, Run, merge_rows};
use crate::{Database, Error};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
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
}
type Reply = mpsc::SyncSender<Result<(u64, Database), Error>>;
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
    pub fn publish(&self, epoch: u64, run: String, snapshot_isolation: bool) -> Result<(), Error> {
        // Leave room for JSON escaping and a full AppendEntries batch.
        if run.len() > LIMIT / 64 {
            return Err(Error::Unsupported(
                "replicated transaction exceeds transport limit".into(),
            ));
        }
        self.request(Some(Change {
            epoch,
            run,
            snapshot_isolation,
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
    let mut size = [0; 4];
    s.read_exact(&mut size)?;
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
    let s = link.as_mut().unwrap();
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
    let mut deferred = None;
    loop {
        let now = Instant::now();
        let messages = if node.role == Role::Leader && now >= heartbeat {
            heartbeat = now + Duration::from_millis(200);
            node.broadcast()
        } else if node.role != Role::Leader && now >= deadline {
            node.elect()
        } else {
            match deferred
                .take()
                .map(Ok)
                .unwrap_or_else(|| events.recv_timeout(Duration::from_millis(10)))
            {
                Ok(Event::Network(m)) => node.receive(m),
                Ok(Event::Client(change, reply)) => {
                    if node.role != Role::Leader {
                        let _ = reply.send(Err(Error::Unavailable));
                        continue;
                    }
                    let mut clients = vec![(change, reply)];
                    while clients.len() < 16 {
                        match events.try_recv() {
                            Ok(Event::Client(change, reply)) => clients.push((change, reply)),
                            Ok(event) => {
                                deferred = Some(event);
                                break;
                            }
                            Err(_) => break,
                        }
                    }
                    let first = node.hard.log.len() + 1;
                    let requests = clients
                        .into_iter()
                        .enumerate()
                        .map(|(offset, (change, reply))| {
                            pending.insert(first + offset, (node.hard.term, reply));
                            change
                        })
                        .collect::<Vec<_>>();
                    node.propose_batch(requests)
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
        while applied < node.commit {
            let e = &node.hard.log[applied];
            applied += 1;
            let mut conflict = false;
            if let Some(change) = &e.request {
                let stale = change.epoch != epoch;
                let row_run = change.run.starts_with('[');
                let run = if stale && !(row_run && change.snapshot_isolation) {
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
        for m in messages {
            let _ = links[m.to].try_send(m);
        }
    }
}
