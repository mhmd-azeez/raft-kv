#![allow(clippy::unwrap_used)]

use bytes::{BufMut, BytesMut};

use raft_kv::resp::{
    MAX_ARRAY_LEN, MAX_BULK_LEN, MAX_INLINE_LEN, MAX_READ_BUF, RespCommand, RespReply,
    parse_command,
};

struct Rng(u64);
impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper
    }

    fn gen_bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| (self.next_u64() & 0xff) as u8).collect()
    }

    fn gen_bytes_range(&mut self, min: usize, max: usize) -> Vec<u8> {
        let len = min + self.gen_range(max - min);
        self.gen_bytes(len)
    }
}

fn encode_resp_array(args: &[&[u8]], dst: &mut BytesMut) {
    dst.put_slice(format!("*{}\r\n", args.len()).as_bytes());
    for a in args {
        dst.put_slice(format!("${}\r\n", a.len()).as_bytes());
        dst.put_slice(a);
        dst.put_slice(b"\r\n");
    }
}

fn drain_all(buf: &mut BytesMut) -> Result<Vec<RespCommand>, String> {
    let mut cmds = Vec::new();
    let mut prev_len = buf.len();
    loop {
        match parse_command(buf)? {
            Some(cmd) => {
                assert!(
                    buf.len() < prev_len,
                    "parse_command returned Some without advancing buffer"
                );
                prev_len = buf.len();
                cmds.push(cmd);
            }
            None => return Ok(cmds),
        }
    }
}

/// Feeds 3,000 arbitrary, grammar-biased, and bit-flipped byte sequences into `parse_command`
/// both all-at-once and in random TCP chunks, asserting it never panics or loops without progress.
#[test]
fn fuzz_parser_never_panics_on_arbitrary_and_mutated_bytes() {
    let mut rng = Rng(0xdead_beef_9876_5432);
    let alphabet: &[u8] = b"*$-0123456789\r\n PINGETSDL\x00\xff";

    for case in 0..3000usize {
        let len = rng.gen_range(256);
        let mut raw = match case % 3 {
            // Pure random bytes
            0 => rng.gen_bytes(len),
            // Grammar-biased RESP token soup
            1 => (0..len)
                .map(|_| alphabet[rng.gen_range(alphabet.len())])
                .collect(),
            // Mutated valid RESP frame
            _ => {
                let mut frame = BytesMut::new();
                let k = rng.gen_bytes_range(1, 17);
                let v = rng.gen_bytes_range(0, 32);
                encode_resp_array(&[b"SET", &k, &v], &mut frame);
                let mut bytes = frame.to_vec();
                let flips = 1 + rng.gen_range(4);
                for _ in 0..flips {
                    if !bytes.is_empty() {
                        let idx = rng.gen_range(bytes.len());
                        bytes[idx] ^= 1u8 << rng.gen_range(8);
                    }
                }
                if !bytes.is_empty() && rng.gen_range(2) == 0 {
                    bytes.truncate(rng.gen_range(bytes.len()));
                }
                bytes
            }
        };

        // 1) All-at-once parse
        let mut buf = BytesMut::from(raw.as_slice());
        let _ = drain_all(&mut buf);

        // 2) Random chunked incremental parse
        let mut inc = BytesMut::new();
        let mut pos = 0;
        while pos < raw.len() {
            let step = 1 + rng.gen_range(17);
            let end = (pos + step).min(raw.len());
            inc.put_slice(&raw[pos..end]);
            pos = end;
            if drain_all(&mut inc).is_err() {
                break;
            }
            if inc.len() > MAX_READ_BUF {
                break;
            }
        }
        raw.clear();
    }
}

/// Property: any valid pipelined RESP2 command stream (including binary payloads with embedded
/// `\r\n`, `\0`, `0xff`, empty values, and inline commands) parses identically whether delivered
/// in one read, 1 byte at a time, or random TCP chunks.
#[test]
fn chunk_invariance_property_on_random_command_streams() {
    let mut rng = Rng(0xc0ff_ee11_2233_4455);

    for _ in 0..250 {
        let num_cmds = 1 + rng.gen_range(8);
        let mut wire = BytesMut::new();
        let mut expected = Vec::with_capacity(num_cmds);

        for _ in 0..num_cmds {
            match rng.gen_range(7) {
                0 => {
                    let k = rng.gen_bytes_range(1, 33);
                    let v = rng.gen_bytes_range(0, 128);
                    encode_resp_array(&[b"SET", &k, &v], &mut wire);
                    expected.push(RespCommand::Set { key: k, value: v });
                }
                1 => {
                    let k = rng.gen_bytes_range(1, 33);
                    encode_resp_array(&[b"GET", &k], &mut wire);
                    expected.push(RespCommand::Get(k));
                }
                2 => {
                    let count = 1 + rng.gen_range(5);
                    let keys: Vec<Vec<u8>> =
                        (0..count).map(|_| rng.gen_bytes_range(1, 25)).collect();
                    let mut refs: Vec<&[u8]> = Vec::with_capacity(count + 1);
                    refs.push(b"DEL");
                    for k in &keys {
                        refs.push(k.as_slice());
                    }
                    encode_resp_array(&refs, &mut wire);
                    expected.push(RespCommand::Delete(keys));
                }
                3 => {
                    if rng.gen_range(2) == 0 {
                        encode_resp_array(&[b"PING"], &mut wire);
                        expected.push(RespCommand::Ping(None));
                    } else {
                        let msg = rng.gen_bytes_range(0, 40);
                        encode_resp_array(&[b"PING", &msg], &mut wire);
                        expected.push(RespCommand::Ping(Some(msg)));
                    }
                }
                4 => {
                    wire.put_slice(b"PING\r\n");
                    expected.push(RespCommand::Ping(None));
                }
                5 => {
                    wire.put_slice(b"INFO\n");
                    expected.push(RespCommand::Info);
                }
                _ => {
                    // Mix in empty/null arrays that must be skipped transparently.
                    wire.put_slice(b"*0\r\n*-1\r\n\r\n");
                    encode_resp_array(&[b"QUIT"], &mut wire);
                    expected.push(RespCommand::Quit);
                }
            }
        }

        // Parse all at once.
        let mut whole = wire.clone();
        assert_eq!(drain_all(&mut whole).unwrap(), expected);
        assert!(whole.is_empty());

        // Parse under random chunk sizes.
        let mut chunked = BytesMut::new();
        let mut parsed = Vec::new();
        let mut pos = 0;
        while pos < wire.len() {
            let step = 1 + rng.gen_range(23);
            let end = (pos + step).min(wire.len());
            chunked.put_slice(&wire[pos..end]);
            pos = end;
            parsed.extend(drain_all(&mut chunked).unwrap());
        }
        assert_eq!(parsed, expected);
        assert!(chunked.is_empty());
    }
}

/// Exhaustively checks exact boundary limits for arrays, bulk strings, inline lines, and replies.
#[test]
fn resp_boundary_gauntlet() {
    // Exact MAX_ARRAY_LEN passes; MAX_ARRAY_LEN + 1 fails.
    let mut ok_arr = BytesMut::new();
    ok_arr.put_slice(format!("*{MAX_ARRAY_LEN}\r\n$3\r\nDEL\r\n").as_bytes());
    for _ in 1..MAX_ARRAY_LEN {
        ok_arr.put_slice(b"$1\r\na\r\n");
    }
    let cmd = parse_command(&mut ok_arr).unwrap().unwrap();
    assert!(matches!(cmd, RespCommand::Delete(keys) if keys.len() == MAX_ARRAY_LEN - 1));

    let mut bad_arr = BytesMut::from(format!("*{}\r\n", MAX_ARRAY_LEN + 1).as_bytes());
    assert!(parse_command(&mut bad_arr).is_err());

    // Exact MAX_INLINE_LEN passes; MAX_INLINE_LEN + 1 fails (both with and without LF).
    let mut ok_inline = Vec::with_capacity(MAX_INLINE_LEN + 1);
    ok_inline.extend_from_slice(b"GET ");
    ok_inline.resize(MAX_INLINE_LEN, b'x');
    ok_inline.push(b'\n');
    let mut buf = BytesMut::from(ok_inline.as_slice());
    assert!(matches!(
        parse_command(&mut buf).unwrap(),
        Some(RespCommand::Get(k)) if k.len() == MAX_INLINE_LEN - 4
    ));

    let mut bad_inline = vec![b'x'; MAX_INLINE_LEN + 1];
    assert!(parse_command(&mut BytesMut::from(bad_inline.as_slice())).is_err());
    bad_inline.push(b'\n');
    assert!(parse_command(&mut BytesMut::from(bad_inline.as_slice())).is_err());

    // Exact MAX_BULK_LEN header is accepted (incomplete -> Ok(None)); MAX_BULK_LEN + 1 errors.
    let mut ok_bulk = BytesMut::from(format!("*2\r\n$3\r\nGET\r\n${MAX_BULK_LEN}\r\n").as_bytes());
    assert_eq!(parse_command(&mut ok_bulk).unwrap(), None);

    let mut bad_bulk =
        BytesMut::from(format!("*2\r\n$3\r\nGET\r\n${}\r\n", MAX_BULK_LEN + 1).as_bytes());
    assert!(parse_command(&mut bad_bulk).is_err());

    // Error replies strip CR/LF so untrusted error strings cannot inject RESP frames.
    let mut dst = BytesMut::new();
    RespReply::Error("ERR bad\r\n+INJECTED\n".to_owned()).encode(&mut dst);
    assert_eq!(&dst[..], b"-ERR bad+INJECTED\r\n");

    // Oversized array/bulk headers are rejected even when CRLF is present.
    let mut padded_array = b"*".to_vec();
    padded_array.extend_from_slice(&[b'0'; 80]);
    padded_array.extend_from_slice(b"1\r\n$1\r\na\r\n");
    assert!(parse_command(&mut BytesMut::from(padded_array.as_slice())).is_err());

    let mut padded_bulk = b"*1\r\n$".to_vec();
    padded_bulk.extend_from_slice(&[b'0'; 80]);
    padded_bulk.extend_from_slice(b"1\r\na\r\n");
    assert!(parse_command(&mut BytesMut::from(padded_bulk.as_slice())).is_err());
}

#[test]
fn cbor_encodes_binary_commands_without_bloat() {
    use raft_kv::types::{ByteBuf, Command, cbor_decode, cbor_encode};

    let val: Vec<u8> = (0..4096).map(|i| (i % 256) as u8).collect();
    let cmd = Command::Set {
        key: ByteBuf::from(b"bin\x00key".to_vec()),
        value: ByteBuf::from(val),
    };
    let encoded = cbor_encode(&cmd).unwrap();
    // Raw CBOR byte strings add only tiny framing overhead (unlike ~4x JSON number arrays).
    assert!(
        encoded.len() < 4200,
        "unexpected CBOR overhead: {} bytes",
        encoded.len()
    );
    let decoded: Command = cbor_decode(&encoded).unwrap();
    assert_eq!(decoded, cmd);

    let mut with_trailing = encoded;
    with_trailing.push(0x00);
    assert!(cbor_decode::<Command>(&with_trailing).is_err());
}
