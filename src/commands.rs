use std::io::{self, Write};

use metis::Store;

pub const HELP: &str = "Commands: put <key> <value>, get <key>, delete <key>, scan <start> <end>, flush, compact, status, quit";

pub enum Command<'a> {
    Put(&'a [u8], &'a [u8]),
    Get(&'a [u8]),
    Delete(&'a [u8]),
    Scan(&'a [u8], &'a [u8]),
    Flush,
    Compact,
    Status,
    Quit,
}

impl<'a> Command<'a> {
    pub fn parse(line: &'a [u8]) -> io::Result<Option<Self>> {
        let mut words = line
            .split(u8::is_ascii_whitespace)
            .filter(|word| !word.is_empty());
        let command = match (words.next(), words.next(), words.next(), words.next()) {
            (Some(b"put"), Some(key), Some(value), None) => Self::Put(key, value),
            (Some(b"get"), Some(key), None, None) => Self::Get(key),
            (Some(b"delete"), Some(key), None, None) => Self::Delete(key),
            (Some(b"scan"), Some(start), Some(end), None) => Self::Scan(start, end),
            (Some(b"flush"), None, None, None) => Self::Flush,
            (Some(b"compact"), None, None, None) => Self::Compact,
            (Some(b"status"), None, None, None) => Self::Status,
            (Some(b"quit"), None, None, None) => Self::Quit,
            (None, _, _, _) => return Ok(None),
            _ => return Err(io::Error::new(io::ErrorKind::InvalidInput, HELP)),
        };
        Ok(Some(command))
    }

    pub fn execute(&self, store: &mut Store, mut output: impl Write) -> io::Result<()> {
        match *self {
            Self::Put(key, value) => store.put(key, value)?,
            Self::Get(key) => {
                if let Some(value) = store.get(key)? {
                    output.write_all(&value)?;
                    return writeln!(output);
                }
                return writeln!(output, "(missing)");
            }
            Self::Delete(key) => store.delete(key)?,
            Self::Scan(start, end) => {
                for (key, value) in store.scan(start, end)? {
                    writeln!(
                        output,
                        "{}\t{}",
                        String::from_utf8_lossy(&key),
                        String::from_utf8_lossy(&value)
                    )?;
                }
                return Ok(());
            }
            Self::Flush => store.flush()?,
            Self::Compact => store.compact()?,
            Self::Status => return writeln!(output, "role=standalone"),
            Self::Quit => return Ok(()),
        }
        writeln!(output, "OK")
    }
}
