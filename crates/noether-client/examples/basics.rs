//! Logs in, writes, reads, lists in pages and removes, with a server on this computer.
//!
//! **It overwrites the keys `example/1` to `example/5` and removes them at the end, even if
//! they already existed.** It changes no other key.
//!
//! The user needs to read and write in the namespace. With the server running, and `ana`
//! and `app` already created:
//!
//! ```text
//! cargo run -p noether-client --example basics -- 127.0.0.1:18820 ana app
//! ```
//!
//! It asks for the password in the terminal. To read it from a file, put the path of the
//! file at the end. On Linux and macOS, only you can have permission to read or change the
//! file (`chmod 600`). **On Windows, this is not checked**, so make sure of it yourself. The
//! password itself is never an argument, because other programs can see those.

use std::env;
use std::fs::File;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::ops::Bound;
use std::process::ExitCode;

use noether_client::{Client, Error, MAX_PASSWORD, Options, Password};
use zeroize::Zeroizing;

type Failure = Box<dyn std::error::Error>;

const USAGE: &str = "needs ADDRESS USER NAMESPACE [PASSWORD_FILE]";
/// The largest password, and the end of its line.
const LARGEST_FILE: usize = MAX_PASSWORD + 2;

/// What is needed to connect, also again.
struct Login {
    address: SocketAddr,
    user: String,
    password: Zeroizing<String>,
    options: Options,
}

impl Login {
    async fn connect(&self) -> Result<Client, Error> {
        // The copy is wiped from memory too.
        let password = Password::new(String::clone(&self.password));
        // There is no TLS yet, so this has to be asked for by name.
        Client::connect_with_password_without_tls(self.address, &self.user, password, self.options)
            .await
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    // Every request has 10 seconds, unless the options say otherwise.
    let options = Options::default();
    match run(env::args().skip(1), options, &mut io::stdout()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

/// The whole example. It writes to `out` what it does.
pub async fn run(
    args: impl Iterator<Item = String>,
    options: Options,
    out: &mut impl Write,
) -> Result<(), Failure> {
    let args: Vec<_> = args.collect();
    let (address, user, namespace, file) = match &args[..] {
        [address, user, namespace] => (address, user, namespace, None),
        [address, user, namespace, file] => (address, user, namespace, Some(file)),
        _ => return Err(USAGE.into()),
    };
    let login = Login {
        address: address.parse()?,
        user: user.clone(),
        password: match file {
            Some(file) => password_from_file(file)?,
            None => Zeroizing::new(rpassword::prompt_password("Password: ")?),
        },
        options,
    };
    let namespace = namespace.as_bytes();
    let mut client = login.connect().await?;

    for n in 1..=5 {
        let (key, value) = (format!("example/{n}"), format!("value {n}"));
        let value = Some(value.as_bytes());
        change(&mut client, &login, namespace, key.as_bytes(), value, out).await?;
    }
    writeln!(out, "wrote 5 keys")?;

    match client.get(namespace, b"example/1").await? {
        // Escaped, because someone else could have written it, and a terminal obeys some
        // of the bytes that it shows.
        Some(value) => writeln!(out, "read {}", value.escape_ascii())?,
        None => writeln!(out, "someone else removed it")?,
    }

    // Two items at a time. `0` comes right after `/`, so this is every key that starts with
    // `example/`.
    let end = Bound::Excluded(&b"example0"[..]);
    let mut last: Option<Vec<u8>> = None;
    loop {
        let start = match &last {
            Some(key) => Bound::Excluded(&key[..]),
            None => Bound::Included(&b"example/"[..]),
        };
        let page = client.scan(namespace, start, end, 2).await?;
        let keys = page.items.iter().map(|item| item.0.escape_ascii());
        let keys: Vec<_> = keys.map(|key| key.to_string()).collect();
        writeln!(out, "page: {}", keys.join(" "))?;
        last = page.items.last().map(|item| item.0.clone());
        if !page.more || last.is_none() {
            break;
        }
    }

    for n in 1..=5 {
        let key = format!("example/{n}");
        change(&mut client, &login, namespace, key.as_bytes(), None, out).await?;
    }
    writeln!(out, "removed them")?;
    Ok(())
}

/// Writes a value, or removes the key without one.
///
/// If the answer does not come, the write may have been made, or not, or may still be made.
/// The client never repeats it, because only the application knows whether that is right.
/// Making the same change twice is the same as making it once, but **only if the key does
/// not change again**. If it does, the late one can undo the newer change, even a confirmed
/// one, without any warning. There is no known limit for how long it takes, and neither
/// connecting again nor reading the key first avoids it.
///
/// This example does change them again: it writes keys and then removes them. So after a
/// write in doubt, a key can come back even though its removal was confirmed. Here that does
/// little harm, because these keys mean nothing, and another run removes them.
async fn change(
    client: &mut Client,
    login: &Login,
    namespace: &[u8],
    key: &[u8],
    value: Option<&[u8]>,
    out: &mut impl Write,
) -> Result<(), Failure> {
    match change_once(client, namespace, key, value).await {
        Err(Error::UnknownOutcome(cause)) => {
            writeln!(out, "nobody knows if the write was made ({cause}): again")?;
        }
        // Any other error means that it was not made.
        result => return Ok(result?),
    }
    // Only once more. A program that goes on trying should wait longer each time.
    // The connection may be lost, and is never opened again on its own.
    let (step, result) = match login.connect().await {
        Ok(connected) => {
            *client = connected;
            let result = change_once(client, namespace, key, value).await;
            ("repeating the write", result)
        }
        Err(e) => ("connecting again", Err(e)),
    };
    Ok(result.map_err(|e| format!("{} ({step})", still_in_doubt(e)))?)
}

/// What to say when the second try fails too. That one may not have been made, but the first
/// one may have been. Only a confirmed write ends the doubt.
pub fn still_in_doubt(error: Error) -> Error {
    match error {
        Error::UnknownOutcome(_) => error,
        error => Error::UnknownOutcome(Box::new(error)),
    }
}

async fn change_once(
    client: &Client,
    namespace: &[u8],
    key: &[u8],
    value: Option<&[u8]>,
) -> Result<(), Error> {
    match value {
        Some(value) => client.put(namespace, key, value).await,
        None => client.delete(namespace, key).await,
    }
}

/// The password is the only line of the file, which nobody else can have permission to use.
/// The errors never show what is in it, nor the path, in case it is a password by mistake.
fn password_from_file(path: &str) -> Result<Zeroizing<String>, Failure> {
    let failed = |e: io::Error| format!("could not read the password file: {}", e.kind());
    let mut file = File::open(path).map_err(failed)?;
    check_private(&file)?;
    // Wiped at the end, whatever is in it. It never grows, which would leave copies behind.
    let mut bytes = Zeroizing::new([0; LARGEST_FILE + 1]);
    let mut len = 0;
    while len < bytes.len() {
        match file.read(&mut bytes[len..]) {
            Ok(0) => break,
            Ok(n) => len += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(failed(e).into()),
        }
    }
    if len > LARGEST_FILE {
        return Err("the password file is too large".into());
    }
    let text = str::from_utf8(&bytes[..len]).map_err(|_| "the password file is not UTF-8 text")?;
    let line = text.strip_suffix('\n').unwrap_or(text);
    let line = line.strip_suffix('\r').unwrap_or(line);
    Ok(Zeroizing::new(line.to_owned()))
}

/// It looks at the open file, so it cannot be swapped for another one after this.
#[cfg(unix)]
fn check_private(file: &File) -> Result<(), Failure> {
    use std::os::unix::fs::PermissionsExt;
    let metadata = file.metadata();
    let metadata =
        metadata.map_err(|e| format!("could not check the password file: {}", e.kind()))?;
    if metadata.permissions().mode() & 0o077 == 0 {
        return Ok(());
    }
    Err("other users can use the password file; run chmod 600 on it".into())
}

/// There is no such check on Windows.
#[cfg(not(unix))]
fn check_private(_: &File) -> Result<(), Failure> {
    Ok(())
}
