//! The protocol against wrong, hostile and extreme messages.

use std::ops::Bound;

use noether_server::protocol::{
    ErrorCode, LEN, MAX_FRAME, MAX_FRAME_BEFORE_LOGIN, MAX_PASSWORD, MAX_SCAN_BYTES, MAX_USER,
    Refused, Request, Response, VERSION, frame_len,
};
use noether_storage::{MAX_KEY, MAX_NAME, MAX_SCAN, MAX_VALUE};
use proptest::collection::vec;
use proptest::prelude::*;

/// A whole frame, checked, without its length field.
fn body(whole: &[u8]) -> &[u8] {
    let (len, rest) = whole.split_first_chunk::<LEN>().unwrap();
    assert_eq!(frame_len(*len, MAX_FRAME), Ok(rest.len()));
    rest
}

fn request(request: Request<'_>) -> Vec<u8> {
    let mut out = Vec::new();
    request.encode(7, &mut out).unwrap();
    body(&out).to_vec()
}

fn response(response: Response<'_>) -> Vec<u8> {
    let mut out = Vec::new();
    response.encode(7, &mut out).unwrap();
    body(&out).to_vec()
}

fn raw(kind: u8, body: &[&[u8]]) -> Vec<u8> {
    let mut out = vec![VERSION, kind, 7, 0, 0, 0, 0, 0, 0, 0];
    out.extend(body.concat());
    out
}

fn refused(frame: &[u8]) -> (u64, ErrorCode) {
    let Refused { id, code } = Request::decode(frame).unwrap_err();
    (id, code)
}

fn requests() -> Vec<Request<'static>> {
    let (namespace, key) = (&b"users"[..], &b"ana"[..]);
    vec![
        Request::Login {
            user: "root",
            password: "secret",
        },
        Request::Get { namespace, key },
        Request::Put {
            namespace,
            key,
            value: b"one",
        },
        Request::Put {
            namespace,
            key,
            value: b"",
        },
        Request::Delete { namespace, key },
        Request::Scan {
            namespace,
            start: Bound::Included(b"a"),
            end: Bound::Excluded(b"b"),
            limit: 10,
        },
        Request::Scan {
            namespace,
            start: Bound::Unbounded,
            end: Bound::Unbounded,
            limit: MAX_SCAN as u32,
        },
    ]
}

fn responses() -> Vec<Response<'static>> {
    let mut all = vec![
        Response::Done,
        Response::Value(b"one"),
        Response::Value(b""),
        Response::NotFound,
        Response::Items {
            items: vec![],
            more: false,
        },
        Response::Items {
            items: vec![(b"ana", b"one"), (b"bia", b"")],
            more: true,
        },
    ];
    all.extend(ErrorCode::ALL.iter().map(|code| Response::Error(*code)));
    all.push(Response::UnknownError(200));
    all
}

/// Clients in other languages depend on these bytes. If this test fails, the change
/// needs a new version of the protocol.
#[test]
fn the_bytes_do_not_change() {
    let id = [0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01];
    let mut out = Vec::new();
    let scan = Request::Scan {
        namespace: b"n",
        start: Bound::Included(b"a"),
        end: Bound::Excluded(b"bc"),
        limit: 258,
    };
    scan.encode(0x0102030405060708, &mut out).unwrap();
    let rest = b"\x01n\x01\x01\0a\x02\x02\0bc\x02\x01\0\0";
    assert_eq!(out, [&[25, 0, 0, 0, 1, 5], &id[..], &rest[..]].concat());

    let expected: [&[u8]; 7] = [
        b"\x01\x04root\x06\0secret",
        b"\x02\x05users\x03\0ana",
        b"\x03\x05users\x03\0ana\x03\0\0\0one",
        b"\x03\x05users\x03\0ana\0\0\0\0",
        b"\x04\x05users\x03\0ana",
        b"\x05\x05users\x01\x01\0a\x02\x01\0b\x0a\0\0\0",
        b"\x05\x05users\0\0\xe8\x03\0\0",
    ];
    for (message, bytes) in requests().into_iter().zip(expected) {
        assert_eq!(request(message), raw(bytes[0], &[&bytes[1..]]));
    }
    let expected: [&[u8]; 6] = [
        b"\x01",
        b"\x02\x03\0\0\0one",
        b"\x02\0\0\0\0",
        b"\x03",
        b"\x04\0\0\0",
        b"\x04\x02\0\x01\x03\0ana\x03\0\0\0one\x03\0bia\0\0\0\0",
    ];
    for (message, bytes) in responses().into_iter().zip(expected) {
        assert_eq!(response(message), raw(bytes[0], &[&bytes[1..]]));
    }
    for (code, byte) in ErrorCode::ALL.iter().zip(1..) {
        assert_eq!(response(Response::Error(*code)), raw(5, &[&[byte]]));
    }
}

#[test]
fn messages_survive_the_trip() {
    for message in requests() {
        assert_eq!(Request::decode(&request(message)), Ok((7, message)));
    }
    for message in responses() {
        let bytes = response(message.clone());
        assert_eq!(Response::decode(&bytes), Ok((7, message)));
    }
}

#[test]
fn a_length_above_the_limit_is_refused() {
    for max in [MAX_FRAME_BEFORE_LOGIN, MAX_FRAME] {
        let len = |len: usize| frame_len((len as u32).to_le_bytes(), max);
        assert_eq!(len(max - LEN), Ok(max - LEN));
        assert_eq!(len(max - LEN + 1), Err(ErrorCode::FrameTooLarge));
        assert_eq!(len(u32::MAX as usize), Err(ErrorCode::FrameTooLarge));
        assert_eq!(len(0), Err(ErrorCode::Malformed));
        assert_eq!(len(1), Ok(1));
    }
}

#[test]
fn a_cut_or_longer_message_is_refused() {
    for message in requests() {
        let bytes = request(message);
        for len in 0..bytes.len() {
            // The identifier is only known when it arrived whole.
            let id = if len < 10 { 0 } else { 7 };
            assert_eq!(refused(&bytes[..len]), (id, ErrorCode::Malformed));
        }
        let longer = [&bytes[..], &[0]].concat();
        assert_eq!(refused(&longer), (7, ErrorCode::Malformed));
    }
    for message in responses() {
        let bytes = response(message);
        for len in 0..bytes.len() {
            assert_eq!(Response::decode(&bytes[..len]), Err(ErrorCode::Malformed));
        }
        let longer = [&bytes[..], &[0]].concat();
        assert_eq!(Response::decode(&longer), Err(ErrorCode::Malformed));
    }
}

#[test]
fn the_header_is_checked() {
    let mut bytes = request(requests()[1]);
    // In another version, nothing after the version can be trusted.
    for version in [0, 2, 255] {
        bytes[0] = version;
        assert_eq!(refused(&bytes), (0, ErrorCode::UnsupportedVersion));
        assert_eq!(refused(&bytes[..1]), (0, ErrorCode::UnsupportedVersion));
        let answer = Response::decode(&bytes);
        assert_eq!(answer, Err(ErrorCode::UnsupportedVersion));
    }
    for kind in (0..=0).chain(6..=255) {
        assert_eq!(refused(&raw(kind, &[])), (7, ErrorCode::UnknownRequest));
        let answer = Response::decode(&raw(kind, &[])).unwrap_err();
        assert_eq!(answer, ErrorCode::Malformed);
    }
    let mut no_id = request(requests()[1]);
    no_id[2] = 0;
    assert_eq!(refused(&no_id), (0, ErrorCode::Malformed));
}

/// Without a request to answer, the server can only say why it hangs up.
#[test]
fn only_errors_that_close_the_connection_may_have_no_request() {
    for message in responses() {
        let closes = matches!(&message, Response::Error(code) if code.closes_connection());
        let mut bytes = response(message.clone());
        bytes[2] = 0;
        let expected = if closes {
            Ok((0, message))
        } else {
            Err(ErrorCode::Malformed)
        };
        assert_eq!(Response::decode(&bytes), expected);
    }
}

#[test]
fn limits_are_checked_on_both_sides() {
    let big = vec![b'x'; MAX_FRAME];
    let name = &big[..MAX_NAME];
    let key = &big[..MAX_KEY];
    let long_key = &big[..MAX_KEY + 1];
    let value = &big[..MAX_VALUE];
    let scan = |start, end, limit| Request::Scan {
        namespace: name,
        start,
        end,
        limit,
    };
    let get = |namespace, key| Request::Get { namespace, key };
    let put = |namespace, key, value| Request::Put {
        namespace,
        key,
        value,
    };
    let login = |user, password| Request::Login { user, password };
    let all = Bound::Unbounded;
    let most = MAX_SCAN as u32;
    let text = str::from_utf8(&big).unwrap();
    let user = &text[..MAX_USER];
    let password = &text[..MAX_PASSWORD];

    for message in [
        get(name, key),
        put(name, key, value),
        Request::Delete {
            namespace: name,
            key,
        },
        scan(Bound::Included(key), Bound::Excluded(key), most),
        login(user, password),
    ] {
        assert_eq!(Request::decode(&request(message)), Ok((7, message)));
    }
    let mut out = Vec::new();
    login(user, password).encode(1, &mut out).unwrap();
    assert!(out.len() <= MAX_FRAME_BEFORE_LOGIN);

    let refuse = |message: Request<'_>, code| {
        let mut out = b"before".to_vec();
        assert_eq!(message.encode(7, &mut out), Err(code), "{message:?}");
        assert_eq!(out, b"before");
    };
    refuse(get(b"", key), ErrorCode::NoAccess);
    refuse(get(name, b""), ErrorCode::InvalidKey);
    refuse(get(name, long_key), ErrorCode::InvalidKey);
    refuse(put(name, b"", value), ErrorCode::InvalidKey);
    refuse(
        put(name, key, &big[..MAX_VALUE + 1]),
        ErrorCode::ValueTooLarge,
    );
    refuse(scan(all, all, 0), ErrorCode::InvalidLimit);
    refuse(scan(all, all, most + 1), ErrorCode::InvalidLimit);
    refuse(scan(all, all, u32::MAX), ErrorCode::InvalidLimit);
    refuse(scan(Bound::Included(b""), all, 1), ErrorCode::InvalidKey);
    refuse(
        scan(all, Bound::Excluded(long_key), 1),
        ErrorCode::InvalidKey,
    );
    refuse(login("", password), ErrorCode::LoginFailed);
    refuse(login(user, ""), ErrorCode::LoginFailed);
    refuse(login(&text[..MAX_USER + 1], "x"), ErrorCode::LoginFailed);
    refuse(
        login(user, &text[..MAX_PASSWORD + 1]),
        ErrorCode::LoginFailed,
    );

    // The same, from a client that does not check.
    let medium = |bytes: &[u8]| [&(bytes.len() as u16).to_le_bytes(), bytes].concat();
    let long = |bytes: &[u8]| [&(bytes.len() as u32).to_le_bytes(), bytes].concat();
    let ns: &[u8] = b"\x01n";
    let k: &[u8] = b"\x01\0k";
    for kind in [2, 4] {
        let code = |ns, k| refused(&raw(kind, &[ns, k])).1;
        assert_eq!(code(b"\0", k), ErrorCode::NoAccess);
        assert_eq!(code(ns, b"\0\0"), ErrorCode::InvalidKey);
        assert_eq!(code(ns, &medium(long_key)), ErrorCode::InvalidKey);
    }
    let code = |k: &[u8], v: &[u8]| refused(&raw(3, &[ns, k, &long(v)])).1;
    assert_eq!(code(b"\0\0", b"v"), ErrorCode::InvalidKey);
    assert_eq!(code(&medium(long_key), b"v"), ErrorCode::InvalidKey);
    assert_eq!(code(k, &big[..MAX_VALUE + 1]), ErrorCode::ValueTooLarge);
    let code = |start: &[u8], end: &[u8], limit: u32| {
        refused(&raw(5, &[ns, start, end, &limit.to_le_bytes()])).1
    };
    let long_bound = [&[2], &medium(long_key)[..]].concat();
    assert_eq!(code(b"\0", b"\0", 0), ErrorCode::InvalidLimit);
    assert_eq!(code(b"\0", b"\0", most + 1), ErrorCode::InvalidLimit);
    assert_eq!(code(b"\x01\0\0", b"\0", 1), ErrorCode::InvalidKey);
    assert_eq!(code(b"\0", &long_bound, 1), ErrorCode::InvalidKey);
    assert_eq!(code(b"\x03", b"\0", 1), ErrorCode::Malformed);
    let user = |len: usize| [&[len as u8], &big[..len]].concat();
    let code = |user: &[u8], password: &[u8]| refused(&raw(1, &[user, password])).1;
    assert_eq!(code(b"\0", k), ErrorCode::LoginFailed);
    assert_eq!(code(&user(MAX_USER + 1), k), ErrorCode::LoginFailed);
    assert_eq!(code(&user(1), b"\0\0"), ErrorCode::LoginFailed);
    let long_password = medium(&big[..MAX_PASSWORD + 1]);
    assert_eq!(code(&user(1), &long_password), ErrorCode::LoginFailed);
}

/// Names go to the record of permission changes, one per line.
#[test]
fn a_login_is_text() {
    let login = |user, password| Request::Login { user, password };
    let good = login("jos\u{e9}", "a\tb \u{e9}");
    assert_eq!(Request::decode(&request(good)), Ok((7, good)));
    for user in ["root\n", "ro\0ot", "\u{1b}[2J", "root\u{85}"] {
        let result = login(user, "x").encode(7, &mut Vec::new());
        assert_eq!(result, Err(ErrorCode::LoginFailed));
        let bytes = raw(1, &[&[user.len() as u8], user.as_bytes(), b"\x01\0x"]);
        assert_eq!(refused(&bytes), (7, ErrorCode::LoginFailed));
    }
    let latin = raw(1, &[b"\x04jos\xe9", b"\x01\0x"]);
    assert_eq!(refused(&latin), (7, ErrorCode::LoginFailed));
    let latin = raw(1, &[b"\x01r", b"\x01\0\xe9"]);
    assert_eq!(refused(&latin), (7, ErrorCode::LoginFailed));
    // One that makes no sense is still not taken for a wrong password.
    let longer = raw(1, &[b"\x01r", b"\x01\0\xe9", b"!"]);
    assert_eq!(refused(&longer), (7, ErrorCode::Malformed));
}

/// Otherwise, a copy of the password would stay in the memory left behind.
#[test]
fn encoding_a_login_reserves_the_space_first() {
    let password = "p".repeat(MAX_PASSWORD);
    let message = Request::Login {
        user: "root",
        password: &password,
    };
    let mut out = Vec::new();
    message.encode(7, &mut out).unwrap();
    // Growing along the way would leave more room than needed.
    assert_eq!(out.capacity(), out.len());
}

/// A newer server can have new codes, and the client still knows which request failed.
#[test]
fn an_unknown_error_keeps_its_request() {
    let unknown = ErrorCode::ALL.len() as u8 + 1;
    let answer = Response::UnknownError(unknown);
    assert_eq!(Response::decode(&raw(5, &[&[unknown]])), Ok((7, answer)));
    // A known code has only one form.
    for byte in 0..unknown {
        let result = Response::UnknownError(byte).encode(7, &mut Vec::new());
        assert_eq!(result, Err(ErrorCode::Internal));
    }
}

#[test]
fn a_frame_above_the_limit_is_refused_even_without_the_length() {
    let value = vec![b'x'; MAX_VALUE];
    let item = [b"\x01\0k", &(MAX_VALUE as u32).to_le_bytes()[..], &value].concat();
    let bytes = raw(4, &[b"\x02\0\0", &item, &item]);
    assert!(bytes.len() > MAX_FRAME - LEN);
    assert_eq!(Response::decode(&bytes), Err(ErrorCode::FrameTooLarge));
    assert_eq!(refused(&bytes), (0, ErrorCode::FrameTooLarge));
}

/// A length that lies about what follows is not read past the end.
#[test]
fn a_length_inside_the_message_cannot_lie() {
    for bytes in [
        raw(2, &[b"\xff", b"n"]),
        raw(2, &[b"\x01n", b"\xff\xff", b"k"]),
        raw(3, &[b"\x01n", b"\x01\0k", b"\xff\xff\xff\xff", b"v"]),
        raw(3, &[b"\x01n", b"\x01\0k", b"\x02\0\0\0", b"v"]),
        raw(5, &[b"\x01n", b"\x01\xff\xff", b"\0", b"\x01\0\0\0"]),
    ] {
        assert_eq!(refused(&bytes), (7, ErrorCode::Malformed));
    }
    for bytes in [
        raw(2, &[b"\xff\xff\xff\xff", b"v"]),
        raw(4, &[b"\x01\0\0", b"\x01\0k\xff\xff\xff\xff"]),
        // More items than bytes, and more than any scan returns.
        raw(4, &[b"\xe8\x03\0"]),
        raw(4, &[b"\xff\xff\0"]),
        // More to come, but nowhere to continue from.
        raw(4, &[b"\0\0\x01"]),
        raw(4, &[b"\0\0\x02"]),
        // An empty key.
        raw(4, &[b"\x01\0\0", b"\0\0", b"\0\0\0\0"]),
        raw(5, &[&[0]]),
    ] {
        assert_eq!(Response::decode(&bytes), Err(ErrorCode::Malformed));
    }
}

#[test]
fn the_largest_answers_fit() {
    let big = vec![b'x'; MAX_FRAME];
    let value = Response::Value(&big[..MAX_VALUE]);
    assert_eq!(Response::decode(&response(value.clone())), Ok((7, value)));

    // As many bytes and items as a scan can return at once.
    let each = MAX_SCAN_BYTES / MAX_SCAN;
    let mut items = vec![(&big[..each / 2], &big[..each - each / 2]); MAX_SCAN];
    items[0].1 = &big[..each - each / 2 + MAX_SCAN_BYTES % MAX_SCAN];
    let total: usize = items.iter().map(|(k, v)| k.len() + v.len()).sum();
    assert_eq!(total, MAX_SCAN_BYTES);
    let full = Response::Items { items, more: true };
    let mut out = Vec::new();
    full.encode(7, &mut out).unwrap();
    assert_eq!(out.len(), MAX_FRAME);
    assert_eq!(Response::decode(body(&out)), Ok((7, full)));

    let refuse = |message: Response<'_>| {
        let mut out = b"before".to_vec();
        let result = message.encode(7, &mut out);
        assert_eq!(result, Err(ErrorCode::Internal), "{message:?}");
        assert_eq!(out, b"before");
    };
    refuse(Response::Value(&big[..MAX_VALUE + 1]));
    let items = |item, count| Response::Items {
        items: vec![item; count],
        more: false,
    };
    refuse(items((&big[..1], &big[..MAX_VALUE]), 2));
    refuse(items((&big[..1], &[]), MAX_SCAN + 1));
    refuse(items((&[], &[]), 1));
    refuse(items((&big[..MAX_KEY + 1], &[]), 1));
    refuse(Response::Items {
        items: vec![],
        more: true,
    });
}

#[test]
fn contents_do_not_appear_in_messages() {
    let secret = &b"SECRET"[..];
    let shown = [
        format!(
            "{:?}",
            Request::Login {
                user: "SECRET",
                password: "SECRET"
            }
        ),
        format!(
            "{:?}",
            Request::Get {
                namespace: secret,
                key: secret
            }
        ),
        format!(
            "{:?}",
            Request::Put {
                namespace: secret,
                key: secret,
                value: secret
            }
        ),
        format!(
            "{:?}",
            Request::Delete {
                namespace: secret,
                key: secret
            }
        ),
        format!(
            "{:?}",
            Request::Scan {
                namespace: secret,
                start: Bound::Included(secret),
                end: Bound::Excluded(secret),
                limit: 1
            }
        ),
        format!("{:?}", Response::Value(secret)),
        format!(
            "{:?}",
            Response::Items {
                items: vec![(secret, secret)],
                more: false
            }
        ),
    ];
    let bytes = format!("{secret:?}");
    let bytes = bytes.trim_matches(['[', ']']);
    for text in shown {
        assert!(!text.contains("SECRET") && !text.contains(bytes), "{text}");
    }
    // The size of a password helps to guess it.
    assert_eq!(format!("{:?}", requests()[0]), "Login");
}

#[test]
#[should_panic(expected = "zero is not a request identifier")]
fn a_request_needs_an_identifier() {
    let _ = requests()[0].encode(0, &mut Vec::new());
}

#[test]
#[should_panic(expected = "zero is not a request identifier")]
fn an_answer_needs_an_identifier() {
    let _ = Response::Done.encode(0, &mut Vec::new());
}

/// If the bytes are accepted, they are the only way to write that message.
fn check(bytes: &[u8]) {
    let mut out = Vec::new();
    if let Ok((id, message)) = Request::decode(bytes) {
        message.encode(id, &mut out).unwrap();
        assert!(body(&out) == bytes);
    }
    out.clear();
    if let Ok((id, message)) = Response::decode(bytes) {
        message.encode(id, &mut out).unwrap();
        assert!(body(&out) == bytes);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(20_000))]

    #[test]
    fn any_bytes_are_handled(bytes in vec(any::<u8>(), 0..200)) {
        check(&bytes);
    }

    /// Starts as a valid header, to get past the first checks.
    #[test]
    fn any_body_is_handled(kind in 0u8..7, bytes in vec(prop_oneof![0u8..4, any::<u8>()], 0..60)) {
        check(&raw(kind, &[&bytes]));
    }

    #[test]
    fn a_changed_message_is_handled(
        which in any::<prop::sample::Index>(),
        changes in vec((any::<prop::sample::Index>(), any::<u8>()), 1..4),
    ) {
        let mut all: Vec<_> = requests().into_iter().map(request).collect();
        all.extend(responses().into_iter().map(response));
        let bytes = which.get(&all);
        let mut bytes = bytes.clone();
        for (at, byte) in changes {
            let at = at.index(bytes.len());
            bytes[at] = byte;
        }
        check(&bytes);
    }

    #[test]
    fn any_message_survives_the_trip(
        id in 1u64..,
        namespace in vec(any::<u8>(), 1..=MAX_NAME),
        key in vec(any::<u8>(), 1..=MAX_KEY),
        value in vec(any::<u8>(), 0..2000),
        kinds in (0u8..3, 0u8..3),
        limit in 1..=MAX_SCAN as u32,
    ) {
        let bound = |kind| match kind {
            0 => Bound::Unbounded,
            1 => Bound::Included(&key[..]),
            _ => Bound::Excluded(&key[..]),
        };
        let (namespace, key, value) = (&namespace[..], &key[..], &value[..]);
        for message in [
            Request::Get { namespace, key },
            Request::Put { namespace, key, value },
            Request::Delete { namespace, key },
            Request::Scan { namespace, start: bound(kinds.0), end: bound(kinds.1), limit },
        ] {
            let mut out = Vec::new();
            message.encode(id, &mut out).unwrap();
            prop_assert_eq!(Request::decode(body(&out)), Ok((id, message)));
        }
    }
}

/// The server counts the memory of its answers.
#[test]
fn answers_take_up_only_their_size() {
    let big = vec![b'x'; MAX_VALUE];
    let small: Vec<_> = (0..MAX_SCAN).map(|_| (&b"key"[..], &big[..100])).collect();
    for response in [
        Response::Value(&big),
        Response::Items {
            items: small,
            more: true,
        },
        Response::Items {
            items: vec![(b"k", &big)],
            more: false,
        },
    ] {
        let mut out = Vec::new();
        response.encode(7, &mut out).unwrap();
        assert_eq!(out.capacity(), out.len());
    }
}
