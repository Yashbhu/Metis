//! Length-prefixed transport for messages between trusted Raft peers.

use std::io::{self, Read, Write};

use super::disk::{read_entry, read_len, read_u64, write_entry};
use super::{APPEND_BATCH, APPEND_BYTES, Message, Rpc};

const MAGIC: &[u8; 4] = b"MTR1";
const MAX_FRAME: usize = APPEND_BYTES + 128;

pub fn write_message(mut stream: impl Write, message: &Message) -> io::Result<()> {
    let mut payload = MAGIC.to_vec();
    for number in [message.from, message.to, message.term] {
        payload.extend(number.to_le_bytes());
    }
    match &message.rpc {
        Rpc::RequestVote {
            last_index,
            last_term,
        } => {
            payload.push(1);
            payload.extend((*last_index as u64).to_le_bytes());
            payload.extend(last_term.to_le_bytes());
        }
        Rpc::Vote { granted } => {
            payload.push(2);
            payload.push(u8::from(*granted));
        }
        Rpc::Append {
            previous,
            previous_term,
            entries,
            commit,
        } => {
            payload.push(3);
            for number in [
                *previous as u64,
                *previous_term,
                *commit as u64,
                entries.len() as u64,
            ] {
                payload.extend(number.to_le_bytes());
            }
            for entry in entries {
                write_entry(&mut payload, entry);
            }
        }
        Rpc::AppendResult { previous, matched } => {
            payload.push(4);
            payload.extend((*previous as u64).to_le_bytes());
            payload.push(u8::from(matched.is_some()));
            if let Some(index) = matched {
                payload.extend((*index as u64).to_le_bytes());
            }
        }
    }
    if payload.len() > MAX_FRAME {
        return Err(invalid());
    }
    stream.write_all(&(payload.len() as u32).to_be_bytes())?;
    stream.write_all(&payload)
}

pub fn read_message(mut stream: impl Read) -> io::Result<Message> {
    let mut length = [0; 4];
    stream.read_exact(&mut length)?;
    let len = u32::from_be_bytes(length) as usize;
    if len > MAX_FRAME {
        return Err(invalid());
    }
    let mut bytes = vec![0; len];
    stream.read_exact(&mut bytes)?;

    let mut payload = bytes.strip_prefix(MAGIC).ok_or_else(invalid)?;
    let from = read_u64(&mut payload)?;
    let to = read_u64(&mut payload)?;
    let term = read_u64(&mut payload)?;
    let rpc = match byte(&mut payload)? {
        1 => Rpc::RequestVote {
            last_index: read_len(&mut payload)?,
            last_term: read_u64(&mut payload)?,
        },
        2 => Rpc::Vote {
            granted: flag(&mut payload)?,
        },
        3 => {
            let previous = read_len(&mut payload)?;
            let previous_term = read_u64(&mut payload)?;
            let commit = read_len(&mut payload)?;
            let count = read_len(&mut payload)?;
            if count > APPEND_BATCH {
                return Err(invalid());
            }
            let entries = (0..count)
                .map(|_| read_entry(&mut payload))
                .collect::<io::Result<_>>()?;
            Rpc::Append {
                previous,
                previous_term,
                entries,
                commit,
            }
        }
        4 => Rpc::AppendResult {
            previous: read_len(&mut payload)?,
            matched: if flag(&mut payload)? {
                Some(read_len(&mut payload)?)
            } else {
                None
            },
        },
        _ => return Err(invalid()),
    };
    if !payload.is_empty() {
        return Err(invalid());
    }
    Ok(Message {
        from,
        to,
        term,
        rpc,
    })
}

fn byte(input: &mut &[u8]) -> io::Result<u8> {
    let (value, rest) = input.split_first().ok_or_else(invalid)?;
    *input = rest;
    Ok(*value)
}

fn flag(input: &mut &[u8]) -> io::Result<bool> {
    match byte(input)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(invalid()),
    }
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Raft peer frame")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::{Command, Entry};

    #[test]
    fn peer_frame_preserves_binary_puts_tombstones_and_barriers() {
        let message = Message {
            from: 1,
            to: 2,
            term: 3,
            rpc: Rpc::Append {
                previous: 6,
                previous_term: 2,
                commit: 7,
                entries: vec![
                    Entry {
                        term: 3,
                        command: Some(Command::Put {
                            key: b"\0".to_vec(),
                            value: vec![255],
                        }),
                    },
                    Entry {
                        term: 3,
                        command: Some(Command::Delete {
                            key: b"\0".to_vec(),
                        }),
                    },
                    Entry {
                        term: 3,
                        command: None,
                    },
                ],
            },
        };
        let mut frame = Vec::new();
        write_message(&mut frame, &message).unwrap();
        assert_eq!(read_message(frame.as_slice()).unwrap(), message);
        frame.pop();
        assert_eq!(
            read_message(frame.as_slice()).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }

    #[test]
    fn rejects_an_oversized_frame_before_reading_the_body() {
        let oversized = ((MAX_FRAME + 1) as u32).to_be_bytes();
        assert_eq!(
            read_message(oversized.as_slice()).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
}
