//! Runs one Metis replica, with separate peer and client listeners.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fs;
use std::io::{self, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use metis::Store;
use metis::raft::{self, FileStorage, Message, Node, NodeId, Proposal, Role, wire};

use crate::{argument, commands::Command, net, open};

const HEARTBEAT: Duration = Duration::from_millis(75);
const PEER_TIMEOUT: Duration = Duration::from_millis(150);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_UNCOMMITTED: usize = 64;
const EVENT_CAPACITY: usize = 128;
const OUTBOUND_CAPACITY: usize = 4;

#[derive(Clone, Copy)]
struct Member {
    client: SocketAddr,
    peer: SocketAddr,
}

type Reply = mpsc::Sender<io::Result<Vec<u8>>>;

enum Event {
    Peer(Message),
    Client(Request, Reply, Instant),
    Stop(io::Error),
}

enum Request {
    Write(raft::Command),
    Read(Query),
    Flush,
    Compact,
    Status,
}

enum Query {
    Get(Vec<u8>),
    Scan(Vec<u8>, Vec<u8>),
}

struct Pending {
    proposal: Proposal,
    query: Option<Query>,
    deadline: Instant,
    reply: Reply,
}

pub fn serve(dir: &Path, id: &OsString, endpoints: &[OsString]) -> io::Result<()> {
    let id = argument(Some(id), "")?
        .parse::<NodeId>()
        .map_err(|_| invalid("invalid node ID"))?;
    let members = parse_members(endpoints)?;
    let local = members
        .get(&id)
        .ok_or_else(|| invalid("local node ID is missing from membership"))?;
    prepare_directory(dir)?;
    let raft_path = dir.join("raft.state");
    let kv_path = dir.join("kv.log");
    let storage = FileStorage::open(&raft_path)?;
    if kv_path.try_exists()? && !raft_path.try_exists()? {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "existing replica is missing its Raft state",
        ));
    }
    let node = Node::open(id, members.keys().copied().collect(), storage)?;
    let store = open(&kv_path)?;

    let peer_listener = TcpListener::bind(local.peer)?;
    let client_listener = TcpListener::bind(local.client)?;
    let (events, inbox) = mpsc::sync_channel(EVENT_CAPACITY);
    let peers = members
        .iter()
        .filter(|(peer, _)| **peer != id)
        .map(|(&peer, member)| Ok((peer, start_sender(member.peer)?)))
        .collect::<io::Result<_>>()?;

    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let now = Instant::now();
    let mut runtime = Runtime {
        id,
        node,
        store,
        members,
        peers,
        applied: 0,
        pending: Vec::new(),
        election: now,
        heartbeat: now,
        jitter: (seed ^ id ^ u64::from(std::process::id())).max(1),
    };
    runtime.apply_committed()?;
    runtime.reset_election();

    let peer_events = events.clone();
    thread::Builder::new()
        .name("raft-listener".into())
        .spawn(move || {
            let stop = peer_events.clone();
            let result = net::accept(peer_listener, move |stream| {
                stream.set_read_timeout(Some(PEER_TIMEOUT))?;
                let message = wire::read_message(stream)?;
                // Dropping a packet under load is equivalent to losing it in transit.
                let _ = peer_events.try_send(Event::Peer(message));
                Ok(())
            });
            if let Err(error) = result {
                let _ = stop.send(Event::Stop(error));
            }
        })?;

    let client_events = events.clone();
    thread::Builder::new()
        .name("cluster-client-listener".into())
        .spawn(move || {
            let result = net::serve_listener(client_listener, move |command, output| {
                let (reply, response) = mpsc::channel();
                let request = match command {
                    Command::Put(key, value) => Request::Write(raft::Command::Put {
                        key: key.to_vec(),
                        value: value.to_vec(),
                    }),
                    Command::Delete(key) => {
                        Request::Write(raft::Command::Delete { key: key.to_vec() })
                    }
                    Command::Get(key) => Request::Read(Query::Get(key.to_vec())),
                    Command::Scan(start, end) => {
                        Request::Read(Query::Scan(start.to_vec(), end.to_vec()))
                    }
                    Command::Flush => Request::Flush,
                    Command::Compact => Request::Compact,
                    Command::Status => Request::Status,
                    Command::Quit => return Ok(()),
                };
                client_events
                    .try_send(Event::Client(
                        request,
                        reply,
                        Instant::now() + REQUEST_TIMEOUT,
                    ))
                    .map_err(|error| match error {
                        mpsc::TrySendError::Full(_) => {
                            io::Error::new(io::ErrorKind::WouldBlock, "cluster busy")
                        }
                        mpsc::TrySendError::Disconnected(_) => {
                            io::Error::new(io::ErrorKind::NotConnected, "cluster stopped")
                        }
                    })?;
                let bytes = response
                    .recv_timeout(REQUEST_TIMEOUT + HEARTBEAT * 2)
                    .map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::TimedOut,
                            "cluster response unavailable, outcome unknown",
                        )
                    })??;
                output.extend(bytes);
                Ok(())
            });
            if let Err(error) = result {
                let _ = events.send(Event::Stop(error));
            }
        })?;
    runtime.run(inbox)
}

fn prepare_directory(dir: &Path) -> io::Result<()> {
    if dir.as_os_str().is_empty() {
        return Err(invalid("missing cluster data directory"));
    }
    #[cfg(unix)]
    let missing = {
        let mut missing = Vec::new();
        for path in dir.ancestors().filter(|path| !path.as_os_str().is_empty()) {
            if path.try_exists()? {
                break;
            }
            missing.push(path);
        }
        missing
    };
    fs::create_dir_all(dir)?;
    #[cfg(unix)]
    for path in missing {
        // A state-file sync covers the replica directory. Sync newly created
        // directory entries in their parents too, before acknowledging any writes.
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::File::open(parent)?.sync_all()?;
    }
    Ok(())
}

fn parse_members(endpoints: &[OsString]) -> io::Result<BTreeMap<NodeId, Member>> {
    let mut members = BTreeMap::new();
    let mut addresses = BTreeSet::new();
    for endpoint in endpoints {
        let (id, addresses_text) = argument(Some(endpoint), "")?
            .split_once('=')
            .ok_or_else(|| invalid("expected ID=CLIENT_ADDR,PEER_ADDR"))?;
        let (client, peer) = addresses_text
            .split_once(',')
            .ok_or_else(|| invalid("expected client and peer addresses"))?;
        let id = id
            .parse::<NodeId>()
            .map_err(|_| invalid("invalid member ID"))?;
        let parse = |text: &str| -> io::Result<SocketAddr> {
            let address = text
                .parse::<SocketAddr>()
                .map_err(|_| invalid("expected an IP address and port"))?;
            if address.ip().is_unspecified() || address.port() == 0 {
                return Err(invalid(
                    "member addresses must have a concrete IP and nonzero port",
                ));
            }
            Ok(address)
        };
        let (client, peer) = (parse(client)?, parse(peer)?);
        if id == 0
            || members.contains_key(&id)
            || !addresses.insert(client)
            || !addresses.insert(peer)
        {
            return Err(invalid("member IDs and endpoints must be unique"));
        }
        members.insert(id, Member { client, peer });
    }
    Ok(members)
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn start_sender(address: SocketAddr) -> io::Result<SyncSender<Message>> {
    let (out, inbox) = mpsc::sync_channel::<Message>(OUTBOUND_CAPACITY);
    thread::Builder::new()
        .name(format!("raft-to-{address}"))
        .spawn(move || {
            for message in inbox {
                // A later heartbeat, election, or append can recover a lost RPC.
                if let Ok(stream) = TcpStream::connect_timeout(&address, PEER_TIMEOUT)
                    && stream.set_write_timeout(Some(PEER_TIMEOUT)).is_ok()
                {
                    let _ = wire::write_message(stream, &message);
                }
            }
        })?;
    Ok(out)
}

struct Runtime {
    id: NodeId,
    node: Node<FileStorage>,
    store: Store,
    members: BTreeMap<NodeId, Member>,
    peers: BTreeMap<NodeId, SyncSender<Message>>,
    applied: usize,
    pending: Vec<Pending>,
    election: Instant,
    heartbeat: Instant,
    jitter: u64,
}

impl Runtime {
    fn run(&mut self, inbox: Receiver<Event>) -> io::Result<()> {
        loop {
            self.apply_committed()?;
            self.finish_requests();
            let now = Instant::now();
            let deadline = if self.node.role() == Role::Leader {
                if now >= self.heartbeat {
                    self.send(self.node.heartbeat()?);
                    self.heartbeat = now + HEARTBEAT;
                }
                self.heartbeat
            } else {
                if now >= self.election {
                    let step = self.node.campaign()?;
                    self.send(step.messages);
                    self.reset_election();
                    // A single-member cluster can become leader and commit here.
                    self.apply_committed()?;
                }
                self.election
            };
            let timeout = deadline
                .saturating_duration_since(Instant::now())
                .min(HEARTBEAT);
            match inbox.recv_timeout(timeout) {
                Ok(Event::Peer(message)) => {
                    let step = self.node.receive(message)?;
                    if step.reset_election_timer {
                        self.reset_election();
                    }
                    self.send(step.messages);
                }
                Ok(Event::Client(request, reply, deadline)) => {
                    if Instant::now() < deadline {
                        self.request(request, reply, deadline)?;
                    } else {
                        let _ = reply.send(Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "request expired before execution",
                        )));
                    }
                }
                Ok(Event::Stop(error)) => return Err(error),
                Err(RecvTimeoutError::Disconnected) => return Ok(()),
                Err(RecvTimeoutError::Timeout) => {}
            }
        }
    }

    fn reset_election(&mut self) {
        // Different timeouts break simultaneous campaigns. This RNG is only timer jitter.
        self.jitter ^= self.jitter << 13;
        self.jitter ^= self.jitter >> 7;
        self.jitter ^= self.jitter << 17;
        self.election = Instant::now() + Duration::from_millis(350 + self.jitter % 350);
    }

    fn send(&self, messages: Vec<Message>) {
        for message in messages {
            if let Some(peer) = self.peers.get(&message.to) {
                let _ = peer.try_send(message);
            }
        }
    }

    fn request(&mut self, request: Request, reply: Reply, deadline: Instant) -> io::Result<()> {
        let (command, query) = match request {
            Request::Status => {
                let role = match self.node.role() {
                    Role::Leader => "leader",
                    Role::Candidate => "candidate",
                    Role::Follower => "follower",
                };
                let leader = self
                    .node
                    .leader()
                    .map_or_else(|| "-".into(), |id| id.to_string());
                let _ = reply.send(Ok(format!(
                    "role={role} node={} leader={leader}\n",
                    self.id
                )
                .into_bytes()));
                return Ok(());
            }
            Request::Flush | Request::Compact => {
                let mut output = Vec::new();
                let command = if matches!(request, Request::Flush) {
                    Command::Flush
                } else {
                    Command::Compact
                };
                let _ = reply.send(
                    command
                        .execute(&mut self.store, &mut output)
                        .map(|()| output),
                );
                return Ok(());
            }
            Request::Read(Query::Scan(ref start, ref end)) if start > end => {
                let _ = reply.send(Err(invalid("reversed scan bounds")));
                return Ok(());
            }
            Request::Write(command) => (Some(command), None),
            Request::Read(query) => (None, Some(query)),
        };

        if self.node.role() != Role::Leader {
            let info = self
                .node
                .leader()
                .and_then(|id| self.members.get(&id))
                .map_or_else(
                    || "no known leader".to_owned(),
                    |leader| format!("leader at {}", leader.client),
                );
            let _ = reply.send(Err(io::Error::new(
                io::ErrorKind::NotConnected,
                format!("not leader; {info}"),
            )));
            return Ok(());
        }
        if self.node.uncommitted_len() >= MAX_UNCOMMITTED {
            let _ = reply.send(Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "too many uncommitted requests",
            )));
            return Ok(());
        }
        let (proposal, messages) = match command {
            Some(command) => self.node.propose(command)?,
            None => self.node.propose_barrier()?,
        };
        self.pending.push(Pending {
            proposal,
            query,
            deadline,
            reply,
        });
        self.send(messages);
        Ok(())
    }

    fn apply_committed(&mut self) -> io::Result<()> {
        let committed = self.node.committed()?;
        for entry in &committed[self.applied..] {
            match &entry.command {
                Some(raft::Command::Put { key, value }) => self.store.put(key, value)?,
                Some(raft::Command::Delete { key }) => self.store.delete(key)?,
                None => {}
            }
            self.applied += 1;
        }
        Ok(())
    }

    fn finish_requests(&mut self) {
        for pending in std::mem::take(&mut self.pending) {
            if self.node.is_committed(pending.proposal) {
                let mut output = Vec::new();
                let result = match &pending.query {
                    Some(Query::Get(key)) => {
                        Command::Get(key).execute(&mut self.store, &mut output)
                    }
                    Some(Query::Scan(start, end)) => {
                        Command::Scan(start, end).execute(&mut self.store, &mut output)
                    }
                    None => writeln!(output, "OK"),
                };
                let _ = pending.reply.send(result.map(|()| output));
            } else if self.node.role() != Role::Leader || Instant::now() >= pending.deadline {
                let _ = pending.reply.send(Err(io::Error::new(
                    io::ErrorKind::TimedOut, "request did not commit before the deadline or leadership changed; outcome unknown",
                )));
            } else {
                self.pending.push(pending);
            }
        }
    }
}
