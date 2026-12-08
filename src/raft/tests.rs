use std::collections::VecDeque;

use super::*;

const MEMBERS: [NodeId; 3] = [1, 2, 3];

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
