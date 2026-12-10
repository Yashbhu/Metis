use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use metis::Store;

use crate::commands::Command;

const TIMEOUT: Duration = Duration::from_secs(60);
const MAX_CONNECTIONS: usize = 64;
const MAX_REQUEST_BYTES: u64 = 1024 * 1024;

// Responses carry a status byte and a big-endian u64 payload length.
const OK: u8 = 0;
const ERROR: u8 = 1;

pub fn serve(store: Store, address: &str) -> io::Result<()> {
    let listener = TcpListener::bind(address)?;
    let store = Mutex::new(store);
    serve_listener(listener, move |command, output| {
        let mut store = store
            .lock()
            .map_err(|_| io::Error::other("store lock poisoned"))?;
        command.execute(&mut store, output)
    })
}

pub fn serve_listener(
    listener: TcpListener,
    execute: impl Fn(Command<'_>, &mut Vec<u8>) -> io::Result<()> + Send + Sync + 'static,
) -> io::Result<()> {
    println!("Listening on {}", listener.local_addr()?);
    io::stdout().flush()?;
    accept(listener, move |stream| handle(stream, &execute))
}

pub fn accept(
    listener: TcpListener,
    handle: impl Fn(TcpStream) -> io::Result<()> + Send + Sync + 'static,
) -> io::Result<()> {
    let handle = Arc::new(handle);
    let active = Arc::new(AtomicUsize::new(0));
    for stream in listener.incoming() {
        let stream = match stream {
            Ok(stream) => stream,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        if active.load(Ordering::Relaxed) >= MAX_CONNECTIONS {
            drop(stream);
            continue;
        }
        active.fetch_add(1, Ordering::Relaxed);
        let connection = Connection(Arc::clone(&active));
        let handle = Arc::clone(&handle);
        if let Err(error) = thread::Builder::new().spawn(move || {
            let _connection = connection;
            if let Err(error) = handle(stream)
                && !matches!(
                    error.kind(),
                    io::ErrorKind::TimedOut
                        | io::ErrorKind::WouldBlock
                        | io::ErrorKind::BrokenPipe
                        | io::ErrorKind::ConnectionReset
                )
            {
                eprintln!("metis: connection: {error}");
            }
        }) {
            eprintln!("metis: could not start connection: {error}");
        }
    }
    Ok(())
}

struct Connection(Arc<AtomicUsize>);

impl Drop for Connection {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

fn handle(
    mut stream: TcpStream,
    execute: &impl Fn(Command<'_>, &mut Vec<u8>) -> io::Result<()>,
) -> io::Result<()> {
    stream.set_read_timeout(Some(TIMEOUT))?;
    stream.set_write_timeout(Some(TIMEOUT))?;
    stream.set_nodelay(true)?;
    let mut input = BufReader::new(stream.try_clone()?);
    let mut line = Vec::new();
    let mut response = Vec::new();
    loop {
        line.clear();
        response.clear();
        if input
            .by_ref()
            .take(MAX_REQUEST_BYTES + 1)
            .read_until(b'\n', &mut line)?
            == 0
        {
            return Ok(());
        }
        if line.len() as u64 > MAX_REQUEST_BYTES || !line.ends_with(b"\n") {
            return send(
                &mut stream,
                ERROR,
                b"request must end with a newline within 1 MiB\n",
            );
        }
        match Command::parse(&line) {
            Ok(Some(Command::Quit)) => return send(&mut stream, OK, b""),
            Ok(None) => send(&mut stream, OK, b"")?,
            Ok(Some(command)) => match execute(command, &mut response) {
                Ok(()) => send(&mut stream, OK, &response)?,
                Err(error) => send(&mut stream, ERROR, format!("{error}\n").as_bytes())?,
            },
            Err(error) => send(&mut stream, ERROR, format!("{error}\n").as_bytes())?,
        }
    }
}

fn send(stream: &mut TcpStream, status: u8, payload: &[u8]) -> io::Result<()> {
    let mut header = [status; 9];
    header[1..].copy_from_slice(&(payload.len() as u64).to_be_bytes());
    stream.write_all(&header)?;
    stream.write_all(payload)
}

pub fn client(address: &str, command: Option<&str>) -> io::Result<bool> {
    let mut stream = TcpStream::connect(address)?;
    stream.set_nodelay(true)?;
    let mut input = BufReader::new(stream.try_clone()?);
    let mut output = io::stdout().lock();
    let mut errors = io::stderr().lock();

    let mut exchange = |line: &[u8]| -> io::Result<bool> {
        let line = line.strip_suffix(b"\n").unwrap_or(line);
        if line.contains(&b'\n') || line.len() as u64 >= MAX_REQUEST_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected one command under 1 MiB",
            ));
        }
        stream.write_all(line)?;
        stream.write_all(b"\n")?;

        let mut header = [0; 9];
        input.read_exact(&mut header)?;
        let length = u64::from_be_bytes(header[1..].try_into().unwrap());
        let destination: &mut dyn Write = match header[0] {
            OK => &mut output,
            ERROR => &mut errors,
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid response status",
                ));
            }
        };
        if io::copy(&mut input.by_ref().take(length), destination)? != length {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "incomplete response",
            ));
        }
        destination.flush()?;
        Ok(header[0] == OK)
    };

    if let Some(command) = command {
        return exchange(command.as_bytes());
    }

    let mut stdin = io::stdin().lock();
    let mut line = Vec::new();
    let mut success = true;
    while stdin.read_until(b'\n', &mut line)? != 0 {
        success &= exchange(&line)?;
        if matches!(Command::parse(&line), Ok(Some(Command::Quit))) {
            break;
        }
        line.clear();
    }
    Ok(success)
}
