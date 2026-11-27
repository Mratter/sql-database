//! Fixed-membership Raft. The host persists dirty hard state before delivering messages or applying entries.
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub id: u64,
    pub sql: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub term: u64,
    pub request: Option<Request>,
}
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct HardState {
    pub term: u64,
    pub vote: Option<usize>,
    pub log: Vec<Entry>,
}

#[derive(Clone, Debug)]
pub enum Rpc {
    Vote {
        last: usize,
        last_term: u64,
    },
    Ballot(bool),
    Append {
        prev: usize,
        prev_term: u64,
        entries: Vec<Entry>,
        commit: usize,
    },
    Ack {
        prev: usize,
        matched: Option<usize>,
        retry: usize,
    },
}
#[derive(Clone, Debug)]
pub struct Message {
    pub from: usize,
    pub to: usize,
    pub term: u64,
    pub rpc: Rpc,
}
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

pub struct Node {
    pub id: usize,
    pub hard: HardState,
    pub dirty: bool,
    pub role: Role,
    pub commit: usize,
    pub reset_timer: bool,
    peers: usize,
    votes: Vec<bool>,
    matched: Vec<usize>,
    next: Vec<usize>,
}
impl Node {
    pub fn new(id: usize, peers: usize, hard: HardState) -> Self {
        assert!(id < peers && peers >= 3);
        Self {
            id,
            hard,
            peers,
            dirty: false,
            role: Role::Follower,
            commit: 0,
            reset_timer: false,
            votes: vec![false; peers],
            matched: vec![0; peers],
            next: vec![1; peers],
        }
    }
    fn term_at(&self, i: usize) -> u64 {
        if i == 0 { 0 } else { self.hard.log[i - 1].term }
    }
    fn send(&self, to: usize, rpc: Rpc) -> Message {
        Message {
            from: self.id,
            to,
            term: self.hard.term,
            rpc,
        }
    }
    pub fn elect(&mut self) -> Vec<Message> {
        self.hard.term += 1;
        self.hard.vote = Some(self.id);
        self.dirty = true;
        self.reset_timer = true;
        self.role = Role::Candidate;
        self.votes.fill(false);
        self.votes[self.id] = true;
        let last = self.hard.log.len();
        (0..self.peers)
            .filter(|p| *p != self.id)
            .map(|p| {
                self.send(
                    p,
                    Rpc::Vote {
                        last,
                        last_term: self.term_at(last),
                    },
                )
            })
            .collect()
    }
    fn append(&self, p: usize) -> Message {
        let prev = self.next[p] - 1;
        self.send(
            p,
            Rpc::Append {
                prev,
                prev_term: self.term_at(prev),
                entries: self.hard.log[prev..self.hard.log.len().min(prev + 16)].to_vec(),
                commit: self.commit,
            },
        )
    }
    pub fn broadcast(&self) -> Vec<Message> {
        (0..self.peers)
            .filter(|p| *p != self.id)
            .map(|p| self.append(p))
            .collect()
    }
    pub fn propose(&mut self, request: Option<Request>) -> Vec<Message> {
        if self.role != Role::Leader {
            return vec![];
        }
        self.hard.log.push(Entry {
            term: self.hard.term,
            request,
        });
        self.dirty = true;
        self.matched[self.id] = self.hard.log.len();
        self.broadcast()
    }
    pub fn receive(&mut self, m: Message) -> Vec<Message> {
        let p = m.from;
        if m.term > self.hard.term {
            self.hard.term = m.term;
            self.hard.vote = None;
            self.dirty = true;
            self.role = Role::Follower;
        }
        let current = m.term == self.hard.term;
        match m.rpc {
            Rpc::Vote { last, last_term } => {
                let len = self.hard.log.len();
                let grant = current
                    && self.hard.vote.is_none_or(|v| v == p)
                    && (last_term, last) >= (self.term_at(len), len);
                if grant {
                    self.dirty |= self.hard.vote != Some(p);
                    self.hard.vote = Some(p);
                    self.reset_timer = true;
                }
                vec![self.send(p, Rpc::Ballot(grant))]
            }
            Rpc::Ballot(true) if current && self.role == Role::Candidate => {
                self.votes[p] = true;
                if self.votes.iter().filter(|v| **v).count() > self.peers / 2 {
                    self.role = Role::Leader;
                    self.next.fill(self.hard.log.len() + 1);
                    self.matched.fill(0);
                    return self.propose(None);
                }
                vec![]
            }
            Rpc::Append {
                prev,
                prev_term,
                entries,
                commit,
            } => {
                if current {
                    self.role = Role::Follower;
                    self.reset_timer = true;
                }
                let mut matched = None;
                if current && prev <= self.hard.log.len() && self.term_at(prev) == prev_term {
                    let end = prev + entries.len();
                    for (i, e) in (prev..).zip(entries) {
                        if self.hard.log.get(i).is_none_or(|old| old.term != e.term) {
                            assert!(i >= self.commit, "overwriting committed entry");
                            self.hard.log.truncate(i);
                            self.hard.log.push(e);
                            self.dirty = true;
                        }
                    }
                    self.commit = self.commit.max(commit.min(end));
                    matched = Some(end);
                }
                let retry = if prev > self.hard.log.len() {
                    self.hard.log.len() + 1
                } else if prev > 0 {
                    self.hard.log[..prev].partition_point(|e| e.term < self.term_at(prev)) + 1
                } else {
                    1
                };
                vec![self.send(
                    p,
                    Rpc::Ack {
                        prev,
                        matched,
                        retry,
                    },
                )]
            }
            Rpc::Ack {
                prev,
                matched,
                retry,
            } if current && self.role == Role::Leader => {
                if let Some(end) = matched {
                    self.matched[p] = self.matched[p].max(end);
                    self.next[p] = self.matched[p] + 1;
                    let mut matches = self.matched.clone();
                    matches.sort_unstable();
                    let quorum = matches[(self.peers - 1) / 2];
                    if quorum > self.commit && self.term_at(quorum) == self.hard.term {
                        self.commit = quorum;
                    }
                } else if prev > self.matched[p] && self.next[p] == prev + 1 {
                    self.next[p] = retry.min(prev).max(self.matched[p] + 1);
                    return vec![self.append(p)];
                }
                vec![]
            }
            _ => vec![],
        }
    }
}
