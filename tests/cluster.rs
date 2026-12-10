use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const METIS: &str = env!("CARGO_BIN_EXE_metis");

struct Process(Child);

impl Process {
    fn start(dir: &Path, index: usize, config: &[String]) -> Self {
        let id = (index + 1).to_string();
        Self(
            Command::new(METIS)
                .arg("cluster")
                .arg(dir.join(&id))
                .arg(id)
                .args(config)
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Directory(PathBuf);

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn request(address: SocketAddr, line: &str) -> io::Result<(u8, String)> {
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_millis(250))?;
    stream.set_read_timeout(Some(Duration::from_secs(4)))?;
    writeln!(stream, "{line}")?;
    let mut header = [0; 9];
    stream.read_exact(&mut header)?;
    let len = u64::from_be_bytes(header[1..].try_into().unwrap()) as usize;
    assert!(len < 1024);
    let mut data = vec![0; len];
    stream.read_exact(&mut data)?;
    Ok((header[0], String::from_utf8(data).unwrap()))
}

fn wait_for_leader(addresses: &[SocketAddr], processes: &mut [Option<Process>; 3]) -> usize {
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        for (index, process) in processes.iter_mut().enumerate() {
            if let Some(process) = process {
                assert_eq!(
                    process.0.try_wait().unwrap(),
                    None,
                    "node {} exited",
                    index + 1
                );
                if let Ok((0, status)) = request(addresses[index], "status")
                    && status.starts_with("role=leader ")
                {
                    return index;
                }
            }
        }
        assert!(Instant::now() < end, "no leader was elected");
        thread::sleep(Duration::from_millis(30));
    }
}

fn ok(address: SocketAddr, command: &str, expected: &str) {
    assert_eq!(request(address, command).unwrap(), (0, expected.to_owned()));
}

#[test]
fn three_processes_replicate_and_fail_over() {
    // Reserve distinct loopback ports before launching the processes.
    let listeners: Vec<_> = (0..6)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let addresses: Vec<_> = listeners
        .iter()
        .map(|listener| listener.local_addr().unwrap())
        .collect();
    let config: Vec<_> = (0..3)
        .map(|i| format!("{}={},{}", i + 1, addresses[i], addresses[i + 3]))
        .collect();
    drop(listeners);
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = Directory(
        std::env::temp_dir().join(format!("metis-cluster-{}-{stamp}", std::process::id())),
    );
    let mut nodes = std::array::from_fn(|i| Some(Process::start(&dir.0, i, &config)));
    let first = wait_for_leader(&addresses, &mut nodes);
    ok(addresses[first], "put alpha first", "OK\n");
    ok(addresses[first], "put beta second", "OK\n");
    ok(addresses[first], "scan a z", "alpha\tfirst\nbeta\tsecond\n");

    let follower = (first + 1) % 3;
    let redirect = request(addresses[follower], "get alpha").unwrap();
    assert_eq!(redirect.0, 1);
    assert!(
        redirect
            .1
            .contains(&format!("leader at {}", addresses[first]))
    );

    // Kill the leader between client operations and continue through the survivor.
    nodes[first] = None;
    let second = wait_for_leader(&addresses, &mut nodes);
    assert_ne!(first, second);
    ok(addresses[second], "get alpha", "first\n");
    ok(addresses[second], "delete beta", "OK\n");
    ok(addresses[second], "put gamma third", "OK\n");

    // Restart every node from its existing Raft and key-value files.
    nodes.iter_mut().for_each(|node| *node = None);
    nodes = std::array::from_fn(|i| Some(Process::start(&dir.0, i, &config)));
    let leader = wait_for_leader(&addresses, &mut nodes);
    ok(
        addresses[leader],
        "scan a z",
        "alpha\tfirst\ngamma\tthird\n",
    );

    for (i, node) in nodes.iter_mut().enumerate() {
        if i != leader {
            *node = None;
        }
    }
    let rejected = request(addresses[leader], "put isolated value").unwrap();
    assert_eq!(rejected.0, 1);
    assert!(rejected.1.contains("outcome unknown"));
    let read = request(addresses[leader], "get alpha").unwrap();
    assert_eq!(
        read.0, 1,
        "the isolated leader must not serve an unconfirmed read"
    );
}
