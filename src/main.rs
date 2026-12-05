use std::env;
use std::io::{self, BufRead, Write};
use std::process::ExitCode;

use metis::Store;

fn main() -> ExitCode {
    let mut args = env::args_os().skip(1);
    let path = match (args.next(), args.next()) {
        (Some(path), None) => path,
        _ => {
            eprintln!("Usage: metis <log-path>");
            return ExitCode::FAILURE;
        }
    };

    if let Err(error) = Store::create(&path)
        .or_else(|error| {
            if error.kind() == io::ErrorKind::AlreadyExists {
                Store::open(&path)
            } else {
                Err(error)
            }
        })
        .and_then(run)
    {
        eprintln!("metis: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

fn run(mut store: Store) -> io::Result<()> {
    let mut output = io::stdout().lock();
    for line in io::stdin().lock().lines() {
        let line = line?;
        let mut words = line.split_ascii_whitespace();
        match (words.next(), words.next(), words.next(), words.next()) {
            (Some("put"), Some(key), Some(value), None) => {
                store.put(key.as_bytes(), value.as_bytes())?;
                writeln!(output, "OK")?;
            }
            (Some("get"), Some(key), None, None) => match store.get(key.as_bytes())? {
                Some(value) => {
                    output.write_all(&value)?;
                    writeln!(output)?;
                }
                None => writeln!(output, "(missing)")?,
            },
            (Some("delete"), Some(key), None, None) => {
                store.delete(key.as_bytes())?;
                writeln!(output, "OK")?;
            }
            (Some("flush"), None, None, None) => {
                store.flush()?;
                writeln!(output, "OK")?;
            }
            (Some("scan"), Some(start), Some(end), None) => {
                for (key, value) in store.scan(start.as_bytes(), end.as_bytes())? {
                    writeln!(
                        output,
                        "{}\t{}",
                        String::from_utf8_lossy(&key),
                        String::from_utf8_lossy(&value)
                    )?;
                }
            }
            (Some("compact"), None, None, None) => {
                store.compact()?;
                writeln!(output, "OK")?;
            }
            (Some("quit"), None, None, None) => break,
            (None, _, _, _) => continue,
            _ => {
                eprintln!(
                    "Commands: put <key> <value>, get <key>, delete <key>, scan <start> <end>, flush, compact, quit"
                );
            }
        }
        output.flush()?;
    }
    Ok(())
}
