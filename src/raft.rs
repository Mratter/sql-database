//! Raft with joint voter configurations and snapshot installation. Hosts persist term, vote and log changes before acknowledging or applying them. An established leader can replicate a proposal concurrently with its local flush.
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub voters: Option<Voters>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Voters {
    pub old: Vec<usize>,
    pub new: Option<Vec<usize>>,
}

impl Voters {
    pub(crate) fn quorum(&self, accepts: impl Fn(usize) -> bool) -> bool {
        let majority =
            |group: &[usize]| group.iter().filter(|id| accepts(**id)).count() > group.len() / 2;
        majority(&self.old) && self.new.as_ref().is_none_or(|g| majority(g))
    }
    fn contains(&self, id: usize) -> bool {
        self.old.contains(&id) || self.new.as_ref().is_some_and(|g| g.contains(&id))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub index: usize,
    pub term: u64,
    pub state: String,
    #[serde(default)]
    pub voters: Option<Voters>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HardState<T = Request> {
    pub term: u64,
    pub vote: Option<usize>,
    pub log: Vec<Entry<T>>,
    #[serde(default)]
    pub snapshot: Option<std::sync::Arc<Snapshot>>,
}

impl<T> HardState<T> {
    pub fn base(&self) -> usize {
        self.snapshot.as_ref().map_or(0, |s| s.index)
    }
    pub fn last(&self) -> usize {
        self.base() + self.log.len()
    }
    pub fn entry(&self, index: usize) -> Option<&Entry<T>> {
        index
            .checked_sub(self.base() + 1)
            .and_then(|i| self.log.get(i))
    }
}

impl<T> Default for HardState<T> {
    fn default() -> Self {
        Self {
            term: 0,
            vote: None,
            log: vec![],
            snapshot: None,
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
    ReadProbe(u64),
    ReadAck(u64),
    InstallSnapshot(std::sync::Arc<Snapshot>),
    Compacted {
        index: usize,
        term: u64,
    },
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
    pub voters: Voters,
    config_index: usize,
    votes: Vec<bool>,
    matched: Vec<usize>,
    next: Vec<usize>,
}
impl<T: Clone> Node<T> {
    pub(crate) fn ready_to_read(&self) -> bool {
        self.role == Role::Leader && self.commit > 0 && self.term_at(self.commit) == self.hard.term
    }
    pub(crate) fn read_probes(&self, context: u64) -> Vec<Message<T>> {
        (0..self.peers)
            .filter(|&peer| peer != self.id)
            .map(|peer| self.send(peer, Rpc::ReadProbe(context)))
            .collect()
    }
    pub fn new(id: usize, peers: usize, hard: HardState<T>) -> Self {
        assert!(id < peers && peers >= 3);
        let commit = hard.base();
        let (config_index, voters) = Self::configuration(&hard, peers, hard.last());
        Self {
            id,
            hard,
            peers,
            voters,
            config_index,
            dirty: false,
            role: Role::Follower,
            commit,
            reset_timer: false,
            votes: vec![false; peers],
            matched: vec![0; peers],
            next: vec![1; peers],
        }
    }
    fn configuration(hard: &HardState<T>, peers: usize, at: usize) -> (usize, Voters) {
        hard.log[..at - hard.base()]
            .iter()
            .enumerate()
            .rev()
            .find_map(|(i, e)| e.voters.clone().map(|v| (hard.base() + i + 1, v)))
            .or_else(|| {
                hard.snapshot
                    .as_ref()
                    .and_then(|s| s.voters.clone().map(|v| (s.index, v)))
            })
            .unwrap_or_else(|| {
                (
                    0,
                    Voters {
                        old: (0..peers).collect(),
                        new: None,
                    },
                )
            })
    }
    fn update_voters(&mut self) {
        (self.config_index, self.voters) =
            Self::configuration(&self.hard, self.peers, self.hard.last());
    }
    fn propose_voters(&mut self, voters: Voters) -> Vec<Message<T>> {
        self.voters = voters.clone();
        self.hard.log.push(Entry {
            term: self.hard.term,
            request: None,
            voters: Some(voters),
        });
        self.config_index = self.hard.last();
        self.matched[self.id] = self.hard.last();
        self.dirty = true;
        self.broadcast()
    }
    pub fn reconfigure(&mut self, ids: Vec<usize>) -> Vec<Message<T>> {
        if self.role != Role::Leader
            || self.voters.new.is_some()
            || self.config_index > self.commit
            || self.term_at(self.commit) != self.hard.term
            || ids.is_empty()
            || ids.iter().any(|id| *id >= self.peers)
            || ids.windows(2).any(|p| p[0] >= p[1])
            || ids == self.voters.old
        {
            return vec![];
        }
        self.propose_voters(Voters {
            old: self.voters.old.clone(),
            new: Some(ids),
        })
    }
    fn term_at(&self, i: usize) -> u64 {
        if i == self.hard.base() {
            return self.hard.snapshot.as_ref().map_or(0, |s| s.term);
        }
        self.hard.entry(i).expect("term outside retained log").term
    }
    pub fn compact(&mut self, index: usize, state: String) {
        assert!(self.hard.base() < index && index <= self.commit);
        let term = self.term_at(index);
        let voters = Some(Self::configuration(&self.hard, self.peers, index).1);
        self.hard.log.drain(..index - self.hard.base());
        self.hard.snapshot = Some(std::sync::Arc::new(Snapshot {
            index,
            term,
            state,
            voters,
        }));
        self.dirty = true;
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
        if !self.voters.contains(self.id) {
            self.reset_timer = true;
            return vec![];
        }
        self.hard.term += 1;
        self.hard.vote = Some(self.id);
        self.dirty = true;
        self.reset_timer = true;
        self.role = Role::Candidate;
        self.votes.fill(false);
        self.votes[self.id] = true;
        let last = self.hard.last();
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
        if prev < self.hard.base() {
            return self.send(
                p,
                Rpc::InstallSnapshot(self.hard.snapshot.as_ref().unwrap().clone()),
            );
        }
        let offset = prev - self.hard.base();
        self.send(
            p,
            Rpc::Append {
                prev,
                prev_term: self.term_at(prev),
                entries: self.hard.log[offset..self.hard.log.len().min(offset + 16)].to_vec(),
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
                voters: None,
            }));
        self.dirty = true;
        self.matched[self.id] = self.hard.last();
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
            Rpc::ReadProbe(context) if current => {
                self.role = Role::Follower;
                self.reset_timer = true;
                vec![self.send(p, Rpc::ReadAck(context))]
            }
            Rpc::ReadProbe(_) => vec![self.send(p, Rpc::Ballot(false))],
            Rpc::Vote { last, last_term } => {
                let len = self.hard.last();
                let grant = current
                    && self.voters.contains(self.id)
                    && self.voters.contains(p)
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
                if self.voters.quorum(|id| self.votes[id]) {
                    self.role = Role::Leader;
                    self.next.fill(self.hard.last() + 1);
                    self.matched.fill(0);
                    return self.propose(None);
                }
                vec![]
            }
            Rpc::InstallSnapshot(snapshot) if current => {
                self.role = Role::Follower;
                self.reset_timer = true;
                let index = snapshot.index;
                if index > self.commit {
                    let keep_suffix = self
                        .hard
                        .entry(index)
                        .is_some_and(|e| e.term == snapshot.term);
                    if keep_suffix {
                        self.hard.log.drain(..index - self.hard.base());
                    } else {
                        self.hard.log.clear();
                    }
                    self.hard.snapshot = Some(snapshot);
                    self.update_voters();
                    self.commit = index;
                    self.dirty = true;
                }
                vec![self.send(
                    p,
                    Rpc::Ack {
                        prev: index,
                        matched: Some(index),
                        retry: 0,
                    },
                )]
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
                if current && prev < self.hard.base() {
                    let snapshot = self.hard.snapshot.as_ref().unwrap();
                    return vec![self.send(
                        p,
                        Rpc::Compacted {
                            index: snapshot.index,
                            term: snapshot.term,
                        },
                    )];
                }
                let mut matched = None;
                if current
                    && (self.hard.base()..=self.hard.last()).contains(&prev)
                    && self.term_at(prev) == prev_term
                {
                    let end = prev + entries.len();
                    for (i, e) in (prev - self.hard.base()..).zip(entries) {
                        if self.hard.log.get(i).is_none_or(|old| old.term != e.term) {
                            assert!(
                                i + self.hard.base() >= self.commit,
                                "overwriting committed entry"
                            );
                            let configuration_changed =
                                self.config_index > i + self.hard.base() || e.voters.is_some();
                            self.hard.log.truncate(i);
                            self.hard.log.push(e);
                            if configuration_changed {
                                self.update_voters();
                            }
                            self.dirty = true;
                        }
                    }
                    self.commit = self.commit.max(commit.min(end));
                    matched = Some(end);
                }
                let retry = if prev > self.hard.last() {
                    self.hard.last() + 1
                } else if prev > self.hard.base() {
                    self.hard.base()
                        + self.hard.log[..prev - self.hard.base()]
                            .partition_point(|e| e.term < self.term_at(prev))
                        + 1
                } else {
                    self.hard.base() + 1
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
            Rpc::Compacted { index, term } if current && self.role == Role::Leader => {
                if index < self.hard.base() {
                    return vec![self.append(p)];
                }
                if index <= self.hard.last()
                    && self.term_at(index) == term
                    && index > self.matched[p]
                {
                    self.matched[p] = index;
                    self.next[p] = index + 1;
                    return vec![self.append(p)];
                }
                vec![]
            }
            Rpc::Ack {
                prev,
                matched,
                retry,
            } if current && self.role == Role::Leader => {
                if let Some(end) = matched {
                    if end > self.hard.last() || end < prev {
                        return vec![];
                    }
                    self.matched[p] = self.matched[p].max(end);
                    self.next[p] = self.matched[p] + 1;
                    let mut positions = self.matched.clone();
                    positions.sort_unstable();
                    let quorum = positions
                        .into_iter()
                        .rev()
                        .find(|&n| self.voters.quorum(|id| self.matched[id] >= n))
                        .unwrap_or(0);
                    if quorum > self.commit && self.term_at(quorum) == self.hard.term {
                        self.commit = quorum;
                        if self.config_index <= quorum {
                            if let Some(new) = &self.voters.new {
                                return self.propose_voters(Voters {
                                    old: new.clone(),
                                    new: None,
                                });
                            }
                            if !self.voters.contains(self.id) {
                                self.role = Role::Follower;
                            }
                        }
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejection_before_checkpoint_reports_a_verifiable_boundary() {
        let mut follower = Node::<Request>::new(1, 3, HardState::default());
        follower.hard.term = 1;
        follower.hard.log = vec![
            Entry {
                term: 1,
                request: None,
                voters: None
            };
            8
        ];
        follower.commit = 8;
        let mut leader = Node::new(0, 3, follower.hard.clone());
        leader.role = Role::Leader;
        follower.compact(8, String::new());
        let old_probe = leader.append(1);
        let response = follower.receive(old_probe).pop().unwrap();
        let next = leader.receive(response).pop().unwrap();
        assert!(matches!(
            next.rpc,
            Rpc::Append {
                prev: 8,
                prev_term: 1,
                ..
            }
        ));
    }
}
