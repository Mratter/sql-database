//! Loopback multi-process host for the same Raft state transitions used by the simulator.
//! Only the leader serves requests. Both a fresh snapshot and a commit need a majority.
use crate::cluster_log::Log;
use crate::raft::{HardState, Message, Node, Role};
use crate::storage::Run;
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
    pub fn publish(&self, epoch: u64, run: &Run) -> Result<(), Error> {
        let run = serde_json::to_string(run).map_err(|e| Error::Storage(e.to_string()))?;
        // Leave room for JSON escaping and a full AppendEntries batch.
        if run.len() > LIMIT / 64 {
            return Err(Error::Unsupported(
                "replicated transaction exceeds transport limit".into(),
            ));
        }
        self.request(Some(Change { epoch, run })).map(|_| ())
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
    let mut pending = BTreeMap::<usize, (u64, Reply)>::new();
    loop {
        let now = Instant::now();
        let messages = if node.role == Role::Leader && now >= heartbeat {
            heartbeat = now + Duration::from_millis(200);
            node.broadcast()
        } else if node.role != Role::Leader && now >= deadline {
            node.elect()
        } else {
            match events.recv_timeout(Duration::from_millis(10)) {
                Ok(Event::Network(m)) => node.receive(m),
                Ok(Event::Client(change, reply)) => {
                    if node.role != Role::Leader {
                        let _ = reply.send(Err(Error::Unavailable));
                        continue;
                    }
                    let messages = node.propose(change);
                    pending.insert(node.hard.log.len(), (node.hard.term, reply));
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
        while applied < node.commit {
            let e = &node.hard.log[applied];
            applied += 1;
            let mut conflict = false;
            if let Some(change) = &e.request {
                if change.epoch != epoch {
                    conflict = true;
                } else {
                    let run: Run = serde_json::from_str(&change.run)?;
                    for (name, t) in run {
                        if let Some(mut t) = t {
                            Arc::make_mut(&mut t).rebuild().map_err(|e| {
                                io::Error::other(format!("invalid replicated table: {e:?}"))
                            })?;
                            db.tables.insert(name, t);
                        } else {
                            db.tables.remove(&name);
                        }
                    }
                    epoch = applied as u64;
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
