//! One RESP command at a time, against the store.
//!
//! A server keeps its received bytes and calls [`step`] until it returns
//! [`Step::NeedMore`]. Replies are appended to the server's output buffer,
//! except for a GET whose item is on the device: [`Step::Disk`] hands the
//! server a read to perform, after which [`finish_get`] (or the server's own
//! zero-copy path over [`Store::finish_disk`]) produces the reply.

use resp_proto::{Command, ParseError, ParseOptions, Value};

use crate::store::{DiskRead, Finish, Get, SetResult, Store, bulk};

/// Large enough for a 16 MiB value with room to spare.
pub const MAX_VALUE: usize = 64 << 20;

const OPTIONS: ParseOptions = ParseOptions::new().max_bulk_string_len(MAX_VALUE);

pub enum Step {
    /// The input holds no complete command.
    NeedMore,
    /// A command of this many bytes was handled and its reply appended.
    Done(usize),
    /// A GET of this many bytes needs this read from the device.
    Disk(usize, DiskRead),
    /// A SET of this many bytes found no free buffer. It was not stored:
    /// wait for a flush, then step the same bytes again.
    Busy(usize),
    /// Malformed input; an error reply was appended. Close after sending it.
    Close,
}

pub fn step(store: &Store, input: &[u8], out: &mut Vec<u8>) -> Step {
    let (command, used) = match Command::parse_with_options(input, &OPTIONS) {
        Ok(parsed) => parsed,
        Err(ParseError::Incomplete) => return Step::NeedMore,
        Err(ParseError::UnknownCommand(_)) | Err(ParseError::WrongArity(_)) => {
            // Skip the whole array and say no.
            return match Value::parse_with_options(input, &OPTIONS) {
                Ok((_, used)) => {
                    out.extend_from_slice(b"-ERR unsupported command\r\n");
                    Step::Done(used)
                }
                Err(ParseError::Incomplete) => Step::NeedMore,
                Err(_) => close(out),
            };
        }
        Err(_) => return close(out),
    };
    match command {
        Command::Get { key } => match store.get(key, out) {
            Get::Hit => Step::Done(used),
            Get::Miss => {
                out.extend_from_slice(b"$-1\r\n");
                Step::Done(used)
            }
            Get::Disk(read) => Step::Disk(used, read),
        },
        Command::Set { key, value, .. } => match store.set(key, value) {
            SetResult::Stored => {
                out.extend_from_slice(b"+OK\r\n");
                Step::Done(used)
            }
            SetResult::Busy => Step::Busy(used),
            SetResult::TooLarge => {
                out.extend_from_slice(b"-ERR value too large\r\n");
                Step::Done(used)
            }
            SetResult::IndexFull => {
                out.extend_from_slice(b"-ERR index full\r\n");
                Step::Done(used)
            }
        },
        Command::Del { key } => {
            out.extend_from_slice(if store.delete(key) {
                b":1\r\n"
            } else {
                b":0\r\n"
            });
            Step::Done(used)
        }
        Command::Ping => {
            out.extend_from_slice(b"+PONG\r\n");
            Step::Done(used)
        }
        Command::Config { .. } => {
            out.extend_from_slice(b"*0\r\n");
            Step::Done(used)
        }
        Command::FlushDb | Command::FlushAll => {
            out.extend_from_slice(b"+OK\r\n");
            Step::Done(used)
        }
        _ => {
            out.extend_from_slice(b"-ERR unsupported command\r\n");
            Step::Done(used)
        }
    }
}

fn close(out: &mut Vec<u8>) -> Step {
    out.extend_from_slice(b"-ERR protocol error\r\n");
    Step::Close
}

/// The reply to a GET whose read completed with `buf`, copied into `out`, or
/// the next read if the item was longer than the first.
pub fn finish_get(
    store: &Store,
    read: &DiskRead,
    buf: &[u8],
    out: &mut Vec<u8>,
) -> Option<DiskRead> {
    match store.finish_disk(read, buf) {
        Finish::Value(range) => bulk(&buf[range], out),
        Finish::Miss => out.extend_from_slice(b"$-1\r\n"),
        Finish::Retry(next) => return Some(next),
    }
    None
}
