//! Fixed-membership Raft. The host persists dirty hard state before delivering messages or applying entries.
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub id: u64,
    pub sql: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry<T = Request> {
    pub term: u64,
    pub request: Option<T>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HardState<T = Request> {
    pub term: u64,
    pub vote: Option<usize>,
    pub log: Vec<Entry<T>>,
}

impl<T> Default for HardState<T> {
    fn default() -> Self {
        Self {
            term: 0,
            vote: None,
            log: vec![],
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Rpc<T = Request> {
    Vote {
        last: usize,
        last_term: u64,
    },
    Ballot(bool),
    Append {
        prev: usize,
        prev_term: u64,
        entries: Vec<Entry<T>>,
        commit: usize,
    },
    Ack {
        prev: usize,
        matched: Option<usize>,
        retry: usize,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Message<T = Request> {
    pub from: usize,
    pub to: usize,
    pub term: u64,
    pub rpc: Rpc<T>,
}
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

pub struct Node<T = Request> {
    pub id: usize,
    pub hard: HardState<T>,
    pub dirty: bool,
    pub role: Role,
    pub commit: usize,
    pub reset_timer: bool,
    peers: usize,
    votes: Vec<bool>,
    matched: Vec<usize>,
    next: Vec<usize>,
}
impl<T: Clone> Node<T> {
    pub fn new(id: usize, peers: usize, hard: HardState<T>) -> Self {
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
    fn send(&self, to: usize, rpc: Rpc<T>) -> Message<T> {
        Message {
            from: self.id,
            to,
            term: self.hard.term,
            rpc,
        }
    }
    pub fn elect(&mut self) -> Vec<Message<T>> {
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
    fn append(&self, p: usize) -> Message<T> {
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
    pub fn broadcast(&self) -> Vec<Message<T>> {
        (0..self.peers)
            .filter(|p| *p != self.id)
            .map(|p| self.append(p))
            .collect()
    }
    pub fn propose(&mut self, request: Option<T>) -> Vec<Message<T>> {
        self.propose_batch(std::iter::once(request))
    }
    pub fn propose_batch(
        &mut self,
        requests: impl IntoIterator<Item = Option<T>>,
    ) -> Vec<Message<T>> {
        if self.role != Role::Leader {
            return vec![];
        }
        self.hard
            .log
            .extend(requests.into_iter().map(|request| Entry {
                term: self.hard.term,
                request,
            }));
        self.dirty = true;
        self.matched[self.id] = self.hard.log.len();
        self.broadcast()
    }
    pub fn receive(&mut self, m: Message<T>) -> Vec<Message<T>> {
        let p = m.from;
        if m.to != self.id || p == self.id || p >= self.peers {
            return vec![];
        }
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
                    if end > self.hard.log.len() || end < prev {
                        return vec![];
                    }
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
