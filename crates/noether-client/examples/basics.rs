//! Logs in, writes, reads, lists in pages and removes, with a server on this computer.
//!
//! The user needs to read and write in the namespace. It only uses keys that start with
//! `example/`, and removes them at the end. With the server running, and `ana` and `app`
//! already created:
//!
//! ```text
//! cargo run -p noether-client --example basics -- 127.0.0.1:18820 ana app
//! ```
//!
//! It asks for the password in the terminal. To read it from a file, which only you should
//! be able to read, put the path of the file at the end. The password itself is never an
//! argument, because other programs can see those.

use std::io::{self, Write};
use std::net::SocketAddr;
use std::ops::Bound;
use std::process::ExitCode;
use std::{env, fs};

use noether_client::{Client, Error, Options, Password};
use zeroize::Zeroizing;

type Failure = Box<dyn std::error::Error>;

const USAGE: &str = "needs ADDRESS USER NAMESPACE [PASSWORD_FILE]";

/// What is needed to connect, also again.
struct Login {
    address: SocketAddr,
    user: String,
    password: Zeroizing<String>,
}

impl Login {
    async fn connect(&self) -> Result<Client, Error> {
        // The copy is wiped from memory too.
        let password = Password::new(String::clone(&self.password));
        // There is no TLS yet, so this has to be asked for by name.
        Client::connect_with_password_without_tls(
            self.address,
            &self.user,
            password,
            Options::default(),
        )
        .await
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(env::args().skip(1), &mut io::stdout()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

/// The whole example. It writes to `out` what it does.
pub async fn run(args: impl Iterator<Item = String>, out: &mut impl Write) -> Result<(), Failure> {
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
        Some(value) => writeln!(out, "read {}", String::from_utf8_lossy(&value))?,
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
        let keys: Vec<_> = page.items.iter().map(|item| &item.0[..]).collect();
        writeln!(out, "page: {}", String::from_utf8_lossy(&keys.join(&b' ')))?;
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
/// Here it is: nobody else writes these keys, and making the same change twice is the same
/// as making it once. Something like adding one to a number would need another way, such as
/// a key of its own for each operation, that can be read later.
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
    // The connection may be lost, and is never opened again on its own.
    *client = login.connect().await?;
    // Only once more. A program that goes on trying should wait longer each time.
    Ok(change_once(client, namespace, key, value).await?)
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

/// The password is the only line of the file. The errors never show what is in it, nor the
/// path, in case it is a password by mistake.
fn password_from_file(path: &str) -> Result<Zeroizing<String>, Failure> {
    let text = fs::read_to_string(path).map(Zeroizing::new);
    let text = text.map_err(|e| format!("could not read the password file: {}", e.kind()))?;
    let line = text.strip_suffix('\n').unwrap_or(&text);
    let line = line.strip_suffix('\r').unwrap_or(line);
    Ok(Zeroizing::new(line.to_owned()))
}
