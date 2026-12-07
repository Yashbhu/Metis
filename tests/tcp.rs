use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const METIS: &str = env!("CARGO_BIN_EXE_metis");

struct Server(Child);

impl Server {
    fn start(path: &Path) -> (Self, String) {
        let mut server = Self(
            Command::new(METIS)
                .arg("serve")
                .arg(path)
                .arg("127.0.0.1:0")
                .stdout(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let mut output = BufReader::new(server.0.stdout.take().unwrap());
        let mut line = String::new();
        output.read_line(&mut line).unwrap();
        let address = line
            .trim_end()
            .strip_prefix("Listening on ")
            .expect("server should bind")
            .to_owned();
        (server, address)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn request(stream: &mut TcpStream, request: &str) -> (u8, String) {
    stream.write_all(request.as_bytes()).unwrap();
    let mut header = [0; 9];
    stream.read_exact(&mut header).unwrap();
    let mut bytes = vec![0; u64::from_be_bytes(header[1..].try_into().unwrap()) as usize];
    stream.read_exact(&mut bytes).unwrap();
    (header[0], String::from_utf8(bytes).unwrap())
}

struct TestDirectory(std::path::PathBuf);

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn concurrent_tcp_clients_and_restart() {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let directory = TestDirectory(
        std::env::temp_dir().join(format!("metis-tcp-{}-{stamp}", std::process::id())),
    );
    std::fs::create_dir(&directory.0).unwrap();
    let path = directory.0.join("store");
    let (server, address) = Server::start(&path);
    thread::scope(|scope| {
        for client in 0..8 {
            let address = &address;
            scope.spawn(move || {
                let mut stream = TcpStream::connect(address).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                for row in 0..10 {
                    let key = format!("client-{client}-{row}");
                    assert_eq!(
                        request(&mut stream, &format!("put {key} value\n")),
                        (0, "OK\n".into())
                    );
                    assert_eq!(
                        request(&mut stream, &format!("get {key}\n")),
                        (0, "value\n".into())
                    );
                }
                assert_eq!(request(&mut stream, "quit\n"), (0, String::new()));
            });
        }
    });

    let mut stream = TcpStream::connect(&address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    assert_eq!(request(&mut stream, "unknown\n").0, 1);
    assert_eq!(request(&mut stream, "flush\n"), (0, "OK\n".into()));
    assert_eq!(
        request(&mut stream, "delete client-0-0\n"),
        (0, "OK\n".into())
    );
    drop(server);

    let (_server, address) = Server::start(&path);
    let scan = Command::new(METIS)
        .args(["client", &address, "scan", "client-", "d"])
        .output()
        .unwrap();
    assert!(scan.status.success());
    let rows = String::from_utf8(scan.stdout).unwrap();
    assert_eq!(rows.lines().count(), 79);
    assert!(!rows.contains("client-0-0\t"));
    assert!(rows.contains("client-7-9\tvalue\n"));

    let mut stream = TcpStream::connect(&address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    assert_eq!(
        request(&mut stream, "get client-0-0\n"),
        (0, "(missing)\n".into())
    );
}
