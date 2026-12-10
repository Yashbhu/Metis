mod cluster;
mod commands;
mod net;

use std::env;
use std::ffi::OsString;
use std::io::{self, BufRead, Write};
use std::path::Path;
use std::process::ExitCode;

use metis::Store;

use commands::Command;

const DEFAULT_ADDRESS: &str = "127.0.0.1:7411";

fn main() -> ExitCode {
    let args: Vec<_> = env::args_os().skip(1).collect();
    match run(&args) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("metis: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[OsString]) -> io::Result<bool> {
    match args {
        [path] if path != "serve" && path != "client" && path != "cluster" => {
            local(open(path.as_ref())?)?
        }
        [mode, path, address @ ..] if mode == "serve" && address.len() <= 1 => {
            let address = argument(address.first(), DEFAULT_ADDRESS)?;
            net::serve(open(path.as_ref())?, address)?;
        }
        [mode, dir, id, members @ ..] if mode == "cluster" && !members.is_empty() => {
            cluster::serve(dir.as_ref(), id, members)?;
        }
        [mode, address, command @ ..] if mode == "client" => {
            let address = argument(Some(address), DEFAULT_ADDRESS)?;
            let command = command
                .iter()
                .map(|word| argument(Some(word), ""))
                .collect::<io::Result<Vec<_>>>()?
                .join(" ");
            return net::client(address, (!command.is_empty()).then_some(command.as_str()));
        }
        [mode] if mode == "client" => return net::client(DEFAULT_ADDRESS, None),
        _ => {
            eprintln!(
                "Usage: metis <log-path> | metis serve <log-path> [address] | metis client [address [command...]] | metis cluster <data-dir> <id> <id=client,peer>..."
            );
            return Ok(false);
        }
    }
    Ok(true)
}

fn argument<'a>(value: Option<&'a OsString>, default: &'a str) -> io::Result<&'a str> {
    value.map_or(Ok(default), |value| {
        value
            .to_str()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "expected UTF-8 argument"))
    })
}

fn open(path: &Path) -> io::Result<Store> {
    Store::create(path).or_else(|error| {
        if error.kind() == io::ErrorKind::AlreadyExists {
            Store::open(path)
        } else {
            Err(error)
        }
    })
}

fn local(mut store: Store) -> io::Result<()> {
    let mut output = io::stdout().lock();
    for line in io::stdin().lock().lines() {
        match Command::parse(line?.as_bytes()) {
            Ok(Some(Command::Quit)) => break,
            Ok(Some(command)) => {
                command.execute(&mut store, &mut output)?;
                output.flush()?;
            }
            Ok(None) => {}
            Err(error) => eprintln!("{error}"),
        }
    }
    Ok(())
}
