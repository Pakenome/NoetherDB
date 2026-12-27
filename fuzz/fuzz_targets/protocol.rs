//! No bytes may crash the parser, and what it accepts has only one encoding.

#![no_main]

use libfuzzer_sys::fuzz_target;
use noether_server::protocol::{LEN, MAX_FRAME, Request, Response, frame_len};

fuzz_target!(|bytes: &[u8]| {
    let mut out = Vec::new();
    if let Ok((id, message)) = Request::decode(bytes) {
        let _ = format!("{message:?}");
        message.encode(id, &mut out).unwrap();
        assert!(&out[LEN..] == bytes);
    }
    out.clear();
    if let Ok((id, message)) = Response::decode(bytes) {
        let _ = format!("{message:?}");
        message.encode(id, &mut out).unwrap();
        assert!(&out[LEN..] == bytes);
    }
    if let Some((field, _)) = bytes.split_first_chunk() {
        assert!(
            frame_len(*field, MAX_FRAME).is_ok_and(|len| len <= MAX_FRAME - LEN)
                || u32::from_le_bytes(*field) as usize > MAX_FRAME - LEN
                || *field == [0; LEN]
        );
    }
});
