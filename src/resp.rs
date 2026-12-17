use bytes::{Buf, BufMut, BytesMut};

pub const MAX_BULK_LEN: usize = 4 * 1024 * 1024;
pub const MAX_ARRAY_LEN: usize = 1024;
pub const MAX_INLINE_LEN: usize = 64 * 1024;
pub const MAX_READ_BUF: usize = MAX_BULK_LEN + 64 * 1024;
const MAX_HEADER_LEN: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RespCommand {
    Ping(Option<Vec<u8>>),
    Get(Vec<u8>),
    Set { key: Vec<u8>, value: Vec<u8> },
    Delete(Vec<Vec<u8>>),
    Info,
    Quit,
    ReplyError(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RespReply {
    Simple(&'static str),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
}

impl RespReply {
    pub fn encode(&self, dst: &mut BytesMut) {
        match self {
            Self::Simple(s) => {
                dst.put_u8(b'+');
                dst.put_slice(s.as_bytes());
                dst.put_slice(b"\r\n");
            }
            Self::Error(msg) => {
                dst.put_u8(b'-');
                for b in msg.bytes().filter(|&b| b != b'\r' && b != b'\n') {
                    dst.put_u8(b);
                }
                dst.put_slice(b"\r\n");
            }
            Self::Integer(n) => {
                dst.put_u8(b':');
                dst.put_slice(n.to_string().as_bytes());
                dst.put_slice(b"\r\n");
            }
            Self::Bulk(None) => dst.put_slice(b"$-1\r\n"),
            Self::Bulk(Some(bytes)) => {
                dst.put_u8(b'$');
                dst.put_slice(bytes.len().to_string().as_bytes());
                dst.put_slice(b"\r\n");
                dst.put_slice(bytes);
                dst.put_slice(b"\r\n");
            }
        }
    }
}

/// Incrementally parses one RESP2 command from `buf`, leaving `buf` unchanged on `Ok(None)`.
pub fn parse_command(buf: &mut BytesMut) -> Result<Option<RespCommand>, String> {
    loop {
        if buf.is_empty() {
            return Ok(None);
        }
        let parsed = if buf[0] == b'*' {
            parse_array(buf)?
        } else {
            parse_inline(buf)?
        };
        let Some((args, consumed)) = parsed else {
            return Ok(None);
        };
        buf.advance(consumed);
        if !args.is_empty() {
            return Ok(Some(decode_command(args)));
        }
    }
}

fn find_crlf_bounded(data: &[u8], max_len: usize) -> Option<usize> {
    let limit = data.len().min(max_len + 2);
    data[..limit].windows(2).position(|w| w == b"\r\n")
}

type ParsedArgs = (Vec<Vec<u8>>, usize);

fn parse_array(data: &[u8]) -> Result<Option<ParsedArgs>, String> {
    let Some(header_end) = find_crlf_bounded(data, MAX_HEADER_LEN) else {
        return if data.len() > MAX_HEADER_LEN {
            Err("malformed array header".to_owned())
        } else {
            Ok(None)
        };
    };
    let count: isize = std::str::from_utf8(&data[1..header_end])
        .map_err(|_| "invalid array header")?
        .parse()
        .map_err(|_| "invalid array length")?;
    if count <= 0 {
        return Ok(Some((Vec::new(), header_end + 2)));
    }
    let count = count as usize;
    if count > MAX_ARRAY_LEN {
        return Err(format!(
            "array length {count} exceeds limit {MAX_ARRAY_LEN}"
        ));
    }

    // Collect byte spans first so incomplete reads never allocate or copy arguments.
    let mut pos = header_end + 2;
    let mut spans = Vec::with_capacity(count);
    for _ in 0..count {
        if pos >= data.len() {
            return Ok(None);
        }
        if data[pos] != b'$' {
            return Err("expected bulk string '$'".to_owned());
        }
        let Some(len_rel) = find_crlf_bounded(&data[pos..], MAX_HEADER_LEN) else {
            return if data.len() - pos > MAX_HEADER_LEN {
                Err("malformed bulk length".to_owned())
            } else {
                Ok(None)
            };
        };
        let len: usize = std::str::from_utf8(&data[pos + 1..pos + len_rel])
            .map_err(|_| "invalid bulk length")?
            .parse()
            .map_err(|_| "invalid bulk length")?;
        if len > MAX_BULK_LEN {
            return Err(format!("bulk length {len} exceeds limit {MAX_BULK_LEN}"));
        }
        let body_start = pos + len_rel + 2;
        let body_end = body_start.checked_add(len).ok_or("bulk length overflow")?;
        let frame_end = body_end.checked_add(2).ok_or("bulk length overflow")?;
        if data.len() < frame_end {
            return Ok(None);
        }
        if &data[body_end..frame_end] != b"\r\n" {
            return Err("bulk string missing CRLF".to_owned());
        }
        spans.push((body_start, body_end));
        pos = frame_end;
    }
    let args = spans
        .into_iter()
        .map(|(s, e)| data[s..e].to_vec())
        .collect();
    Ok(Some((args, pos)))
}

fn parse_inline(data: &[u8]) -> Result<Option<ParsedArgs>, String> {
    let Some(lf) = data.iter().position(|&b| b == b'\n') else {
        return if data.len() > MAX_INLINE_LEN {
            Err("inline command too long".to_owned())
        } else {
            Ok(None)
        };
    };
    if lf > MAX_INLINE_LEN {
        return Err("inline command too long".to_owned());
    }
    let line = if lf > 0 && data[lf - 1] == b'\r' {
        &data[..lf - 1]
    } else {
        &data[..lf]
    };
    let mut args = Vec::new();
    for part in line
        .split(|b| b.is_ascii_whitespace())
        .filter(|p| !p.is_empty())
    {
        if args.len() >= MAX_ARRAY_LEN {
            return Err(format!(
                "inline argument count exceeds limit {MAX_ARRAY_LEN}"
            ));
        }
        args.push(part.to_vec());
    }
    Ok(Some((args, lf + 1)))
}

fn decode_command(args: Vec<Vec<u8>>) -> RespCommand {
    let argc = args.len();
    let mut iter = args.into_iter();
    let Some(cmd_raw) = iter.next() else {
        return RespCommand::ReplyError("ERR empty command".to_owned());
    };
    let name = String::from_utf8_lossy(&cmd_raw).to_ascii_uppercase();
    match name.as_str() {
        "PING" if argc == 1 => RespCommand::Ping(None),
        "PING" if argc == 2 => RespCommand::Ping(iter.next()),
        "GET" if argc == 2 => RespCommand::Get(iter.next().unwrap_or_default()),
        "SET" if argc == 3 => RespCommand::Set {
            key: iter.next().unwrap_or_default(),
            value: iter.next().unwrap_or_default(),
        },
        "DEL" if argc >= 2 => RespCommand::Delete(iter.collect()),
        "INFO" => RespCommand::Info,
        "QUIT" => RespCommand::Quit,
        "HELLO" => RespCommand::ReplyError("NOPROTO RESP3 not supported; use RESP2".to_owned()),
        "PING" | "GET" | "SET" | "DEL" => {
            RespCommand::ReplyError(format!("ERR wrong number of arguments for '{name}'"))
        }
        _ => RespCommand::ReplyError(format!("ERR unknown command '{name}'")),
    }
}
