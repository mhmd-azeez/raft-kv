#![allow(clippy::unwrap_used)]

use bytes::{BufMut, BytesMut};
use proptest::prelude::*;

use raft_kv::resp::{
    MAX_ARRAY_LEN, MAX_BULK_LEN, MAX_INLINE_LEN, MAX_READ_BUF, RespCommand, RespReply,
    parse_command,
};
use raft_kv::types::{ByteBuf, Command, cbor_decode, cbor_encode};

fn encode_array(args: &[&[u8]], dst: &mut BytesMut) {
    dst.put_slice(format!("*{}\r\n", args.len()).as_bytes());
    for a in args {
        dst.put_slice(format!("${}\r\n", a.len()).as_bytes());
        dst.put_slice(a);
        dst.put_slice(b"\r\n");
    }
}

fn encode_command(cmd: &RespCommand, dst: &mut BytesMut) {
    match cmd {
        RespCommand::Set { key, value } => encode_array(&[b"SET", key, value], dst),
        RespCommand::Get(key) => encode_array(&[b"GET", key], dst),
        RespCommand::Delete(keys) => {
            let mut refs: Vec<&[u8]> = vec![b"DEL"];
            refs.extend(keys.iter().map(Vec::as_slice));
            encode_array(&refs, dst);
        }
        RespCommand::Ping(None) => dst.put_slice(b"PING\r\n"),
        RespCommand::Ping(Some(msg)) => encode_array(&[b"PING", msg], dst),
        RespCommand::Info => dst.put_slice(b"INFO\n"),
        RespCommand::Quit => {
            dst.put_slice(b"*0\r\n*-1\r\n\r\n");
            encode_array(&[b"QUIT"], dst);
        }
        RespCommand::ReplyError(_) => unreachable!(),
    }
}

fn drain_all(buf: &mut BytesMut) -> Result<Vec<RespCommand>, String> {
    let mut cmds = Vec::new();
    let mut prev = buf.len();
    while let Some(cmd) = parse_command(buf)? {
        assert!(buf.len() < prev, "parser made no progress");
        prev = buf.len();
        cmds.push(cmd);
    }
    Ok(cmds)
}

fn arb_command() -> impl Strategy<Value = RespCommand> {
    let key = prop::collection::vec(any::<u8>(), 1..32);
    let val = prop::collection::vec(any::<u8>(), 0..96);
    prop_oneof![
        (key.clone(), val.clone()).prop_map(|(key, value)| RespCommand::Set { key, value }),
        key.clone().prop_map(RespCommand::Get),
        prop::collection::vec(key, 1..5).prop_map(RespCommand::Delete),
        prop::option::of(val).prop_map(RespCommand::Ping),
        Just(RespCommand::Info),
        Just(RespCommand::Quit),
    ]
}

proptest! {
    #[test]
    fn parser_never_panics_on_arbitrary_bytes(raw in prop::collection::vec(any::<u8>(), 0..512)) {
        let _ = drain_all(&mut BytesMut::from(raw.as_slice()));
    }

    #[test]
    fn parser_never_panics_on_token_soup(
        raw in prop::collection::vec(prop::sample::select(b"*$-0123456789\r\n PINGETSDL\x00\xff".to_vec()), 0..256),
        chunks in prop::collection::vec(1usize..17, 1..32),
    ) {
        let mut buf = BytesMut::new();
        let mut pos = 0;
        for step in chunks.into_iter().cycle() {
            if pos >= raw.len() {
                break;
            }
            let end = (pos + step).min(raw.len());
            buf.put_slice(&raw[pos..end]);
            pos = end;
            if drain_all(&mut buf).is_err() || buf.len() > MAX_READ_BUF {
                break;
            }
        }
    }

    #[test]
    fn valid_streams_parse_identically_under_any_chunking(
        cmds in prop::collection::vec(arb_command(), 1..8),
        chunks in prop::collection::vec(1usize..24, 1..32),
    ) {
        let mut wire = BytesMut::new();
        for cmd in &cmds {
            encode_command(cmd, &mut wire);
        }

        let mut whole = wire.clone();
        prop_assert_eq!(drain_all(&mut whole).unwrap(), cmds.clone());
        prop_assert!(whole.is_empty());

        let (mut inc, mut parsed, mut pos) = (BytesMut::new(), Vec::new(), 0);
        for step in chunks.into_iter().cycle() {
            if pos >= wire.len() {
                break;
            }
            let end = (pos + step).min(wire.len());
            inc.put_slice(&wire[pos..end]);
            pos = end;
            parsed.extend(drain_all(&mut inc).unwrap());
        }
        prop_assert_eq!(parsed, cmds);
        prop_assert!(inc.is_empty());
    }
}

#[test]
fn resp_boundaries_and_cbor_encoding() {
    let mut ok_arr = BytesMut::from(format!("*{MAX_ARRAY_LEN}\r\n$3\r\nDEL\r\n").as_bytes());
    for _ in 1..MAX_ARRAY_LEN {
        ok_arr.put_slice(b"$1\r\na\r\n");
    }
    assert!(
        matches!(parse_command(&mut ok_arr).unwrap(), Some(RespCommand::Delete(k)) if k.len() == MAX_ARRAY_LEN - 1)
    );
    assert!(
        parse_command(&mut BytesMut::from(
            format!("*{}\r\n", MAX_ARRAY_LEN + 1).as_bytes()
        ))
        .is_err()
    );

    let mut ok_inline = b"GET ".to_vec();
    ok_inline.resize(MAX_INLINE_LEN, b'x');
    ok_inline.push(b'\n');
    assert!(
        matches!(parse_command(&mut BytesMut::from(ok_inline.as_slice())).unwrap(), Some(RespCommand::Get(k)) if k.len() == MAX_INLINE_LEN - 4)
    );
    let mut bad_inline = vec![b'x'; MAX_INLINE_LEN + 1];
    assert!(parse_command(&mut BytesMut::from(bad_inline.as_slice())).is_err());
    bad_inline.push(b'\n');
    assert!(parse_command(&mut BytesMut::from(bad_inline.as_slice())).is_err());

    assert_eq!(
        parse_command(&mut BytesMut::from(
            format!("*2\r\n$3\r\nGET\r\n${MAX_BULK_LEN}\r\n").as_bytes()
        ))
        .unwrap(),
        None
    );
    assert!(
        parse_command(&mut BytesMut::from(
            format!("*2\r\n$3\r\nGET\r\n${}\r\n", MAX_BULK_LEN + 1).as_bytes()
        ))
        .is_err()
    );
    assert!(
        parse_command(&mut BytesMut::from(
            [&b"*"[..], &[b'0'; 80], b"1\r\n$1\r\na\r\n"]
                .concat()
                .as_slice()
        ))
        .is_err()
    );
    assert!(
        parse_command(&mut BytesMut::from(
            [&b"*1\r\n$"[..], &[b'0'; 80], b"1\r\na\r\n"]
                .concat()
                .as_slice()
        ))
        .is_err()
    );

    let mut dst = BytesMut::new();
    RespReply::Error("ERR bad\r\n+INJECTED\n".to_owned()).encode(&mut dst);
    assert_eq!(&dst[..], b"-ERR bad+INJECTED\r\n");

    let cmd = Command::Set {
        key: ByteBuf::from(b"bin\x00key".to_vec()),
        value: ByteBuf::from((0..4096).map(|i| (i % 256) as u8).collect::<Vec<_>>()),
    };
    let mut encoded = cbor_encode(&cmd).unwrap();
    assert!(
        encoded.len() < 4200,
        "unexpected CBOR size: {}",
        encoded.len()
    );
    assert_eq!(cbor_decode::<Command>(&encoded).unwrap(), cmd);
    encoded.push(0x00);
    assert!(cbor_decode::<Command>(&encoded).is_err());
}
