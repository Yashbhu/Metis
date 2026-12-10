//! Fixed-membership Raft. The caller delivers messages and drives election and heartbeat timers.

mod disk;
pub mod wire;

use std::collections::{BTreeMap, BTreeSet};
use std::io;

pub use disk::FileStorage;

pub type NodeId = u64;
type Term = u64;
type Index = usize;

const APPEND_BATCH: usize = 64;
const APPEND_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub term: Term,
    /// Leaders append an empty entry on election to commit earlier terms safely.
    pub command: Option<Command>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub from: NodeId,
    pub to: NodeId,
    pub term: Term,
    pub rpc: Rpc,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Rpc {
    RequestVote {
        last_index: Index,
        last_term: Term,
    },
    Vote {
        granted: bool,
    },
    Append {
        previous: Index,
        previous_term: Term,
        entries: Vec<Entry>,
        commit: Index,
    },
    AppendResult {
        previous: Index,
        matched: Option<Index>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Proposal {
    pub term: Term,
    pub index: Index,
}

#[derive(Default, Debug)]
pub struct Step {
    pub messages: Vec<Message>,
    /// Only a granted vote or contact from the current leader extends the election deadline.
    pub reset_election_timer: bool,
}

/// A store must make these fields durable before returning success from `save`.
pub trait Storage {
    fn load(&mut self) -> io::Result<Option<DurableState>>;
    fn save(&mut self, state: &DurableState) -> io::Result<()>;

    /// Persist an update whose first `unchanged` log entries match the last durable state.
    fn update(&mut self, state: &DurableState, _unchanged: usize) -> io::Result<()> {
        self.save(state)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DurableState {
    node: NodeId,
    members: Vec<NodeId>,
    term: Term,
    voted_for: Option<NodeId>,
    log: Vec<Entry>,
    commit: Index,
}

#[derive(Default)]
pub struct MemoryStorage(Option<DurableState>);

impl Storage for MemoryStorage {
    fn load(&mut self) -> io::Result<Option<DurableState>> {
        Ok(self.0.clone())
    }

    fn save(&mut self, state: &DurableState) -> io::Result<()> {
        self.0 = Some(state.clone());
        Ok(())
    }
}

struct Progress {
    next: Index,
    matched: Index,
}

pub struct Node<S: Storage> {
    storage: S,
    state: DurableState,
    role: Role,
    leader: Option<NodeId>,
    votes: BTreeSet<NodeId>,
    peers: BTreeMap<NodeId, Progress>,
    dirty: bool,
    unchanged: usize,
    halted: bool,
}

impl<S: Storage> Node<S> {
    pub fn open(id: NodeId, mut members: Vec<NodeId>, mut storage: S) -> io::Result<Self> {
        members.sort_unstable();
        if members.first() == Some(&0)
            || members.binary_search(&id).is_err()
            || members.windows(2).any(|pair| pair[0] == pair[1])
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid Raft membership",
            ));
        }
        let state = match storage.load()? {
            Some(state) if state.node == id && state.members == members => state,
            Some(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Raft node or membership changed",
                ));
            }
            None => {
                let state = DurableState {
                    node: id,
                    members,
                    term: 0,
                    voted_for: None,
                    log: Vec::new(),
                    commit: 0,
                };
                storage.save(&state)?;
                state
            }
        };
        Ok(Self {
            storage,
            unchanged: state.log.len(),
            state,
            role: Role::Follower,
            leader: None,
            votes: BTreeSet::new(),
            peers: BTreeMap::new(),
            dirty: false,
            halted: false,
        })
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }

    pub fn committed(&self) -> io::Result<&[Entry]> {
        self.ensure_running()?;
        Ok(&self.state.log[..self.state.commit])
    }

    pub fn is_committed(&self, proposal: Proposal) -> bool {
        !self.halted
            && proposal.index > 0
            && proposal.index <= self.state.commit
            && self.term_at(proposal.index) == Some(proposal.term)
    }

    /// Call after an election timeout. Starting a campaign also starts a new deadline.
    pub fn campaign(&mut self) -> io::Result<Step> {
        self.ensure_running()?;
        if self.role == Role::Leader {
            return Ok(Step::default());
        }
        let term = self
            .state
            .term
            .checked_add(1)
            .ok_or_else(|| io::Error::other("Raft term exhausted"))?;
        self.follow(term, None);
        self.state.voted_for = Some(self.state.node);
        self.role = Role::Candidate;
        self.votes.insert(self.state.node);
        let last_index = self.state.log.len();
        let last_term = self.term_at(last_index).unwrap();
        let messages = if self.has_quorum(self.votes.len()) {
            self.become_leader()
        } else {
            self.state
                .members
                .iter()
                .copied()
                .filter(|&peer| peer != self.state.node)
                .map(|peer| {
                    self.message(
                        peer,
                        Rpc::RequestVote {
                            last_index,
                            last_term,
                        },
                    )
                })
                .collect()
        };
        self.persist()?;
        Ok(Step {
            messages,
            reset_election_timer: true,
        })
    }

    /// Call at each heartbeat interval. The same messages bring lagging followers up to date.
    pub fn heartbeat(&self) -> io::Result<Vec<Message>> {
        self.ensure_running()?;
        Ok(self.broadcast())
    }

    pub fn propose(&mut self, command: Command) -> io::Result<(Proposal, Vec<Message>)> {
        self.propose_entry(Some(command))
    }

    /// A no-op can act as a quorum barrier before a read.
    pub fn propose_barrier(&mut self) -> io::Result<(Proposal, Vec<Message>)> {
        self.propose_entry(None)
    }

    pub fn uncommitted_len(&self) -> usize {
        self.state.log.len() - self.state.commit
    }

    fn propose_entry(&mut self, command: Option<Command>) -> io::Result<(Proposal, Vec<Message>)> {
        self.ensure_running()?;
        if self.role != Role::Leader {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "Raft proposal requires the leader",
            ));
        }

        self.state.log.push(Entry {
            term: self.state.term,
            command,
        });
        self.dirty = true;
        let proposal = Proposal {
            term: self.state.term,
            index: self.state.log.len(),
        };
        self.advance_commit();
        self.persist()?;
        Ok((proposal, self.broadcast()))
    }

    pub fn receive(&mut self, message: Message) -> io::Result<Step> {
        self.ensure_running()?;
        let Message {
            from,
            to,
            term,
            rpc,
        } = message;
        if to != self.state.node
            || from == to
            || self.state.members.binary_search(&from).is_err()
            || term == 0
        {
            return Ok(Step::default());
        }
        let mut step = Step::default();
        if term < self.state.term {
            match rpc {
                Rpc::RequestVote { .. } => step
                    .messages
                    .push(self.message(from, Rpc::Vote { granted: false })),
                Rpc::Append { previous, .. } => step.messages.push(self.message(
                    from,
                    Rpc::AppendResult {
                        previous,
                        matched: None,
                    },
                )),
                _ => {}
            }
            return Ok(step);
        }
        if term > self.state.term {
            self.follow(term, None);
        }

        match rpc {
            Rpc::RequestVote {
                last_index,
                last_term,
            } => {
                let ours = self.state.log.len();
                let up_to_date = (last_term, last_index) >= (self.term_at(ours).unwrap(), ours);
                let granted = last_term <= term
                    && up_to_date
                    && self.state.voted_for.is_none_or(|id| id == from);
                if granted {
                    self.dirty |= self.state.voted_for != Some(from);
                    self.state.voted_for = Some(from);
                    step.reset_election_timer = true;
                }
                step.messages
                    .push(self.message(from, Rpc::Vote { granted }));
            }
            Rpc::Vote { granted: true } if self.role == Role::Candidate => {
                self.votes.insert(from);
                if self.has_quorum(self.votes.len()) {
                    step.messages = self.become_leader();
                }
            }
            Rpc::Append {
                previous,
                previous_term,
                entries,
                commit,
            } => {
                self.follow(term, Some(from));
                step.reset_election_timer = true;
                let matched = self.append(previous, previous_term, entries, commit);
                step.messages
                    .push(self.message(from, Rpc::AppendResult { previous, matched }));
            }
            Rpc::AppendResult { previous, matched } if self.role == Role::Leader => {
                step.messages = self.record_progress(from, previous, matched);
            }
            _ => {}
        }
        self.persist()?;
        Ok(step)
    }

    fn follow(&mut self, term: Term, leader: Option<NodeId>) {
        if term > self.state.term {
            self.state.term = term;
            self.state.voted_for = None;
            self.dirty = true;
        }
        self.role = Role::Follower;
        self.leader = leader;
        self.votes.clear();
        self.peers.clear();
    }

    fn become_leader(&mut self) -> Vec<Message> {
        self.role = Role::Leader;
        self.leader = Some(self.state.node);
        let next = self.state.log.len() + 1;
        self.peers = self
            .state
            .members
            .iter()
            .copied()
            .filter(|&id| id != self.state.node)
            .map(|id| (id, Progress { next, matched: 0 }))
            .collect();
        self.state.log.push(Entry {
            term: self.state.term,
            command: None,
        });
        self.dirty = true;
        self.advance_commit();
        self.broadcast()
    }

    fn append(
        &mut self,
        previous: Index,
        previous_term: Term,
        entries: Vec<Entry>,
        commit: Index,
    ) -> Option<Index> {
        let matched = previous.checked_add(entries.len())?;
        if self.term_at(previous) != Some(previous_term)
            || entries
                .first()
                .is_some_and(|entry| entry.term == 0 || entry.term < previous_term)
            || entries
                .last()
                .is_some_and(|entry| entry.term > self.state.term)
            || entries.windows(2).any(|pair| pair[0].term > pair[1].term)
        {
            return None;
        }

        // A delayed heartbeat or short replication batch must never truncate a matching suffix.
        if let Some(first) = entries
            .iter()
            .enumerate()
            .position(|(offset, incoming)| self.state.log.get(previous + offset) != Some(incoming))
        {
            let keep = previous + first;
            if keep < self.state.commit
                || self
                    .state
                    .log
                    .get(keep)
                    .is_some_and(|entry| entry.term == entries[first].term)
            {
                return None;
            }
            self.unchanged = self.unchanged.min(keep);
            self.state.log.truncate(keep);
            self.state.log.extend(entries.into_iter().skip(first));
            self.dirty = true;
        }

        let commit = commit.min(matched);
        if commit > self.state.commit {
            self.state.commit = commit;
            self.dirty = true;
        }
        Some(matched)
    }

    fn record_progress(
        &mut self,
        from: NodeId,
        previous: Index,
        matched: Option<Index>,
    ) -> Vec<Message> {
        let end = self.state.log.len();
        let progress = self.peers.get_mut(&from).unwrap();
        match matched {
            Some(matched) if (previous..=end).contains(&matched) && matched >= progress.matched => {
                progress.matched = matched;
                progress.next = progress.next.max(matched + 1);
                if self.advance_commit() {
                    self.broadcast()
                } else if self.peers[&from].next <= end {
                    vec![self.append_message(from)]
                } else {
                    Vec::new()
                }
            }
            None if previous > progress.matched && previous == progress.next - 1 => {
                progress.next -= 1;
                vec![self.append_message(from)]
            }
            _ => Vec::new(),
        }
    }

    fn advance_commit(&mut self) -> bool {
        let next = ((self.state.commit + 1)..=self.state.log.len())
            .rev()
            .find(|&index| {
                self.term_at(index) == Some(self.state.term)
                    && self
                        .has_quorum(1 + self.peers.values().filter(|p| p.matched >= index).count())
            });
        if let Some(index) = next {
            self.state.commit = index;
            self.dirty = true;
            return true;
        }
        false
    }

    fn broadcast(&self) -> Vec<Message> {
        self.peers
            .keys()
            .map(|&peer| self.append_message(peer))
            .collect()
    }

    fn append_message(&self, peer: NodeId) -> Message {
        let previous = self.peers[&peer].next - 1;
        let mut bytes = 0usize;
        let count = self.state.log[previous..]
            .iter()
            .take(APPEND_BATCH)
            .take_while(|entry| {
                let first = bytes == 0;
                let size = match &entry.command {
                    Some(Command::Put { key, value }) => 25 + key.len() + value.len(),
                    Some(Command::Delete { key }) => 17 + key.len(),
                    None => 9,
                };
                bytes = bytes.saturating_add(size);
                first || bytes <= APPEND_BYTES
            })
            .count();
        let end = previous + count;
        self.message(
            peer,
            Rpc::Append {
                previous,
                previous_term: self.term_at(previous).unwrap(),
                entries: self.state.log[previous..end].to_vec(),
                commit: self.state.commit,
            },
        )
    }

    fn message(&self, to: NodeId, rpc: Rpc) -> Message {
        Message {
            from: self.state.node,
            to,
            term: self.state.term,
            rpc,
        }
    }

    fn term_at(&self, index: Index) -> Option<Term> {
        match index {
            0 => Some(0),
            index => self.state.log.get(index - 1).map(|entry| entry.term),
        }
    }

    fn has_quorum(&self, count: usize) -> bool {
        count > self.state.members.len() / 2
    }

    fn ensure_running(&self) -> io::Result<()> {
        if self.halted {
            Err(io::Error::other("Raft storage failed, reopen the node"))
        } else {
            Ok(())
        }
    }

    fn persist(&mut self) -> io::Result<()> {
        if self.dirty {
            if let Err(error) = self.storage.update(&self.state, self.unchanged) {
                // A failed sync may still have reached disk. Stop until recovery resolves it.
                self.halted = true;
                return Err(error);
            }
            self.unchanged = self.state.log.len();
            self.dirty = false;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
