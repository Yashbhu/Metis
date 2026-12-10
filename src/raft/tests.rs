use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use super::*;

const MEMBERS: [NodeId; 3] = [1, 2, 3];

struct Directory(PathBuf);

impl Directory {
    fn create() -> Self {
        static NEXT_ID: AtomicUsize = AtomicUsize::new(0);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "metis-raft-{}-{timestamp}-{id}",
            std::process::id()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn disk_node(dir: &Path, id: NodeId) -> Node<FileStorage> {
    Node::open(
        id,
        MEMBERS.to_vec(),
        FileStorage::open(dir.join(id.to_string())).unwrap(),
    )
    .unwrap()
}

fn put(key: &[u8], value: &[u8]) -> Command {
    Command::Put {
        key: key.to_vec(),
        value: value.to_vec(),
    }
}

fn deliver<S: Storage>(
    nodes: &mut [Option<Node<S>>; 3],
    messages: Vec<Message>,
    connected: impl Fn(NodeId, NodeId) -> bool,
) {
    let mut queue = VecDeque::from(messages);
    for _ in 0..5000 {
        let Some(message) = queue.pop_front() else {
            return;
        };
        if connected(message.from, message.to)
            && let Some(node) = &mut nodes[message.to as usize - 1]
        {
            queue.extend(node.receive(message).unwrap().messages);
            for a in nodes.iter().flatten() {
                for b in nodes.iter().flatten() {
                    if a.state.term == b.state.term
                        && a.role == Role::Leader
                        && b.role == Role::Leader
                    {
                        assert_eq!(
                            a.state.node, b.state.node,
                            "two leaders in term {}",
                            a.state.term
                        );
                    }
                    let a = a.committed().unwrap();
                    let b = b.committed().unwrap();
                    let shared = a.len().min(b.len());
                    assert_eq!(a[..shared], b[..shared], "committed prefixes diverged");
                }
            }
        }
    }
    panic!("replication did not settle");
}

#[test]
fn acknowledged_writes_survive_a_leader_loss_and_restart() {
    let workdir = Directory::create();
    let mut nodes = MEMBERS.map(|id| Some(disk_node(&workdir.0, id)));
    let messages = nodes[0].as_mut().unwrap().campaign().unwrap().messages;
    deliver(&mut nodes, messages, |_, _| true);
    assert_eq!(nodes[0].as_ref().unwrap().role(), Role::Leader);

    let (write, messages) = nodes[0]
        .as_mut()
        .unwrap()
        .propose(put(b"a", b"old"))
        .unwrap();
    assert!(!nodes[0].as_ref().unwrap().is_committed(write));
    // Commit using just one follower, and drop the leader's commit notification.
    let append = messages
        .into_iter()
        .find(|message| message.to == 2)
        .unwrap();
    let response = nodes[1]
        .as_mut()
        .unwrap()
        .receive(append)
        .unwrap()
        .messages
        .pop()
        .unwrap();
    nodes[0].as_mut().unwrap().receive(response).unwrap();
    assert!(nodes[0].as_ref().unwrap().is_committed(write));
    assert!(!nodes[1].as_ref().unwrap().is_committed(write));

    // Restart the follower that acknowledged the log entry, then elect it with the third node.
    nodes[0] = None;
    nodes[1] = None;
    nodes[1] = Some(disk_node(&workdir.0, 2));
    let messages = nodes[1].as_mut().unwrap().campaign().unwrap().messages;
    deliver(&mut nodes, messages, |_, _| true);
    assert!(nodes[1].as_ref().unwrap().is_committed(write));
    assert_eq!(nodes[1].as_ref().unwrap().role(), Role::Leader);

    let (next, messages) = nodes[1]
        .as_mut()
        .unwrap()
        .propose(put(b"b", b"new"))
        .unwrap();
    deliver(&mut nodes, messages, |_, _| true);
    assert!(nodes[1].as_ref().unwrap().is_committed(next));
    nodes[0] = Some(disk_node(&workdir.0, 1));
    let messages = nodes[1].as_ref().unwrap().heartbeat().unwrap();
    deliver(&mut nodes, messages, |_, _| true);
    assert!(nodes[0].as_ref().unwrap().is_committed(next));

    let mut store = crate::Store::create(workdir.0.join("kv")).unwrap();
    for entry in nodes[1].as_ref().unwrap().committed().unwrap() {
        match &entry.command {
            Some(Command::Put { key, value }) => store.put(key, value).unwrap(),
            Some(Command::Delete { key }) => store.delete(key).unwrap(),
            None => {}
        }
    }
    assert_eq!(store.get(b"a").unwrap().as_deref(), Some(&b"old"[..]));
    assert_eq!(store.get(b"b").unwrap().as_deref(), Some(&b"new"[..]));
}

#[test]
fn partitioned_leader_cannot_commit_and_conflicting_suffix_is_repaired() {
    let mut nodes =
        MEMBERS.map(|id| Some(Node::open(id, MEMBERS.to_vec(), MemoryStorage::default()).unwrap()));
    let messages = nodes[0].as_mut().unwrap().campaign().unwrap().messages;
    deliver(&mut nodes, messages, |_, _| true);

    let (orphan, messages) = nodes[0]
        .as_mut()
        .unwrap()
        .propose(put(b"key", b"orphan"))
        .unwrap();
    let heal = |from, to| from != 1 && to != 1;
    deliver(&mut nodes, messages, heal);
    assert!(!nodes[0].as_ref().unwrap().is_committed(orphan));

    let messages = nodes[1].as_mut().unwrap().campaign().unwrap().messages;
    deliver(&mut nodes, messages, heal);
    let (survivor, messages) = nodes[1]
        .as_mut()
        .unwrap()
        .propose(put(b"key", b"majority"))
        .unwrap();
    deliver(&mut nodes, messages, heal);
    assert!(nodes[1].as_ref().unwrap().is_committed(survivor));

    let messages = nodes[1].as_ref().unwrap().heartbeat().unwrap();
    deliver(&mut nodes, messages, |_, _| true);
    let old_leader = nodes[0].as_ref().unwrap();
    assert_eq!(old_leader.role(), Role::Follower);
    assert!(!old_leader.is_committed(orphan));
    assert!(old_leader.is_committed(survivor));
    assert!(
        old_leader
            .state
            .log
            .iter()
            .all(|entry| entry.command != Some(put(b"key", b"orphan")))
    );
}

#[test]
fn persisted_vote_survives_restart_and_stale_candidates_are_rejected() {
    let workdir = Directory::create();
    let vote = |from, term, last_index, last_term| Message {
        from,
        to: 2,
        term,
        rpc: Rpc::RequestVote {
            last_index,
            last_term,
        },
    };
    let mut node = disk_node(&workdir.0, 2);
    let reply = node.receive(vote(1, 1, 0, 0)).unwrap();
    assert!(reply.reset_election_timer);
    assert_eq!(reply.messages[0].rpc, Rpc::Vote { granted: true });
    drop(node);
    let mut node = disk_node(&workdir.0, 2);
    let reply = node.receive(vote(3, 1, 0, 0)).unwrap();
    assert!(!reply.reset_election_timer);
    assert_eq!(reply.messages[0].rpc, Rpc::Vote { granted: false });

    node.receive(Message {
        from: 1,
        to: 2,
        term: 1,
        rpc: Rpc::Append {
            previous: 0,
            previous_term: 0,
            entries: vec![Entry {
                term: 1,
                command: None,
            }],
            commit: 0,
        },
    })
    .unwrap();
    let reply = node.receive(vote(3, 2, 0, 0)).unwrap();
    assert_eq!(reply.messages[0].rpc, Rpc::Vote { granted: false });
}

#[test]
fn delayed_heartbeat_does_not_truncate_entries_or_commit_an_unmatched_suffix() {
    let mut node = Node::open(2, MEMBERS.to_vec(), MemoryStorage::default()).unwrap();
    let append = |term, previous, previous_term, entries, commit| Message {
        from: 1,
        to: 2,
        term,
        rpc: Rpc::Append {
            previous,
            previous_term,
            entries,
            commit,
        },
    };
    let older = Entry {
        term: 1,
        command: Some(put(b"x", b"old")),
    };
    node.receive(append(1, 0, 0, vec![older.clone()], 0))
        .unwrap();
    node.receive(append(2, 0, 0, vec![], 1)).unwrap();
    assert_eq!(node.state.log, vec![older]);
    assert!(node.committed().unwrap().is_empty());
}

#[test]
fn file_storage_rejects_conflicting_membership_and_corrupted_state() {
    let workdir = Directory::create();
    let path = workdir.0.join("1");
    let node = disk_node(&workdir.0, 1);
    assert!(FileStorage::open(&path).is_err());
    drop(node);
    assert!(Node::open(1, vec![1, 2, 4], FileStorage::open(&path).unwrap()).is_err());
    let mut bytes = fs::read(&path).unwrap();
    bytes[12] ^= 1;
    fs::write(&path, bytes).unwrap();
    let error = FileStorage::open(path).unwrap().load().unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
}

#[test]
fn a_persistence_failure_suppresses_replies_and_halts_the_node() {
    let workdir = Directory::create();
    let mut node = disk_node(&workdir.0, 2);
    fs::create_dir(workdir.0.join("2.tmp")).unwrap();
    let vote = Message {
        from: 1,
        to: 2,
        term: 1,
        rpc: Rpc::RequestVote {
            last_index: 0,
            last_term: 0,
        },
    };
    assert!(node.receive(vote).is_err());
    assert!(node.campaign().is_err());
    assert!(node.heartbeat().is_err());
    assert!(node.committed().is_err());
}

#[test]
fn simultaneous_candidates_elect_one_leader_under_reordered_votes() {
    // The two campaigns each queue two requests. Try all 24 request orderings.
    for first in 0..4 {
        for second in (0..4).filter(|slot| *slot != first) {
            for third in (0..4).filter(|slot| *slot != first && *slot != second) {
                let fourth = 6 - first - second - third;
                let mut nodes = MEMBERS.map(|id| {
                    Some(Node::open(id, MEMBERS.to_vec(), MemoryStorage::default()).unwrap())
                });
                let mut messages = nodes[0].as_mut().unwrap().campaign().unwrap().messages;
                messages.extend(nodes[1].as_mut().unwrap().campaign().unwrap().messages);
                let ordered = [first, second, third, fourth].map(|index| messages[index].clone());
                deliver(&mut nodes, ordered.to_vec(), |_, _| true);
                assert_eq!(
                    nodes
                        .iter()
                        .flatten()
                        .filter(|node| node.role() == Role::Leader)
                        .count(),
                    1
                );
            }
        }
    }
}

#[test]
fn lagging_follower_catches_up_across_multiple_append_batches() {
    let mut nodes =
        MEMBERS.map(|id| Some(Node::open(id, MEMBERS.to_vec(), MemoryStorage::default()).unwrap()));
    let connected = |a, b| a != 3 && b != 3;
    let messages = nodes[0].as_mut().unwrap().campaign().unwrap().messages;
    deliver(&mut nodes, messages, connected);
    for index in 0..(APPEND_BATCH * 2 + 1) {
        let command = put(&index.to_le_bytes(), b"value");
        let (proposal, messages) = nodes[0].as_mut().unwrap().propose(command).unwrap();
        deliver(&mut nodes, messages, connected);
        assert!(nodes[0].as_ref().unwrap().is_committed(proposal));
    }
    assert!(nodes[2].as_ref().unwrap().committed().unwrap().is_empty());

    let messages = nodes[0].as_ref().unwrap().heartbeat().unwrap();
    deliver(&mut nodes, messages, |_, _| true);
    assert_eq!(
        nodes[2].as_ref().unwrap().committed().unwrap(),
        nodes[0].as_ref().unwrap().committed().unwrap()
    );
}

#[test]
fn storage_updates_keep_the_durable_prefix_across_votes_and_log_repair() {
    #[derive(Default)]
    struct ObservedStorage {
        inner: MemoryStorage,
        updates: Vec<(usize, usize)>,
    }

    impl Storage for ObservedStorage {
        fn load(&mut self) -> io::Result<Option<DurableState>> {
            self.inner.load()
        }

        fn save(&mut self, state: &DurableState) -> io::Result<()> {
            self.inner.save(state)
        }

        fn update(&mut self, state: &DurableState, unchanged: usize) -> io::Result<()> {
            self.updates.push((unchanged, state.log.len()));
            self.inner.save(state)
        }
    }

    let mut node = Node::open(2, MEMBERS.to_vec(), ObservedStorage::default()).unwrap();
    let first = Entry {
        term: 1,
        command: Some(put(b"stable", b"one")),
    };
    let orphan = Entry {
        term: 1,
        command: Some(put(b"orphan", b"two")),
    };
    node.receive(Message {
        from: 1,
        to: 2,
        term: 1,
        rpc: Rpc::Append {
            previous: 0,
            previous_term: 0,
            entries: vec![first.clone(), orphan],
            commit: 1,
        },
    })
    .unwrap();
    node.receive(Message {
        from: 3,
        to: 2,
        term: 2,
        rpc: Rpc::RequestVote {
            last_index: 2,
            last_term: 1,
        },
    })
    .unwrap();
    let replacement = Entry {
        term: 2,
        command: Some(put(b"stable", b"three")),
    };
    node.receive(Message {
        from: 3,
        to: 2,
        term: 2,
        rpc: Rpc::Append {
            previous: 1,
            previous_term: 1,
            entries: vec![replacement.clone()],
            commit: 2,
        },
    })
    .unwrap();

    assert_eq!(node.storage.updates, [(0, 2), (2, 2), (1, 2)]);
    assert_eq!(node.committed().unwrap(), &[first, replacement]);
}
