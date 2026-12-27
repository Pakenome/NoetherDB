//! Starts the server, or creates its first user.
//!
//! ```text
//! cargo run --release -p noether-server -- create-user --dir data --user ana
//! cargo run --release -p noether-server -- --dir data --namespace app
//! ```

use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;
use std::{env, io};

use noether_server::protocol::MAX_PASSWORD;
use noether_server::{Server, Settings, create_first_user};
use noether_storage::{Db, Error, Options};
use zeroize::Zeroizing;

const DEFAULT_PORT: u16 = 18820;

const HELP: &str = "\
NoetherDB server. It only accepts connections from this computer.

Start the server:
  --dir PATH            directory of the database, created if it does not exist
  --namespace NAME      creates this namespace if it does not exist; can be repeated
  --port N              port on 127.0.0.1 [18820]
  --no-login            accepts requests without login: any program on this computer
                        will be able to read and write all the data

Create the first user, with the server stopped:
  create-user
  --dir PATH            directory of the database, created if it does not exist
  --user NAME           name of the user
  --password-file PATH  reads the password from the only line of this file; without
                        it, asks for the password in the terminal. On Linux and
                        macOS, only its owner can have permission to read it";

type Failure = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, PartialEq)]
enum Command {
    Start(Arguments),
    CreateUser(NewUser),
}

#[derive(Debug, PartialEq)]
struct Arguments {
    dir: PathBuf,
    namespaces: Vec<String>,
    port: u16,
    no_login: bool,
}

#[derive(Debug, PartialEq)]
struct NewUser {
    dir: PathBuf,
    user: String,
    password_file: Option<PathBuf>,
}

fn main() -> ExitCode {
    if env::args().any(|arg| arg == "--help") {
        println!("{HELP}");
        return ExitCode::SUCCESS;
    }
    let result = parse(env::args().skip(1)).and_then(|command| match command {
        Command::Start(arguments) => start(arguments),
        Command::CreateUser(new) => create_user(new),
    });
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn parse(args: impl Iterator<Item = String>) -> Result<Command, Failure> {
    let mut args = args.peekable();
    match args.next_if(|arg| arg == "create-user") {
        Some(_) => parse_new_user(args).map(Command::CreateUser),
        None => parse_start(args).map(Command::Start),
    }
}

fn parse_start(mut args: impl Iterator<Item = String>) -> Result<Arguments, Failure> {
    let (mut dir, mut no_login) = (None, false);
    let mut namespaces = Vec::new();
    let mut port = DEFAULT_PORT;
    while let Some(name) = args.next() {
        if name == "--no-login" {
            no_login = true;
            continue;
        }
        let value = value(&name, &["--dir", "--namespace", "--port"], &mut args)?;
        match &name[..] {
            "--dir" => dir = Some(value.into()),
            "--namespace" => namespaces.push(value),
            _ => port = value.parse().map_err(|_| "--port needs a port number")?,
        }
    }
    Ok(Arguments {
        dir: dir.ok_or("--dir is missing; see --help")?,
        namespaces,
        port,
        no_login,
    })
}

fn parse_new_user(mut args: impl Iterator<Item = String>) -> Result<NewUser, Failure> {
    let (mut dir, mut user, mut password_file) = (None, None, None);
    while let Some(name) = args.next() {
        let value = value(&name, &["--dir", "--user", "--password-file"], &mut args)?;
        match &name[..] {
            "--dir" => dir = Some(value.into()),
            "--user" => user = Some(value),
            _ => password_file = Some(value.into()),
        }
    }
    Ok(NewUser {
        dir: dir.ok_or("--dir is missing; see --help")?,
        user: user.ok_or("--user is missing; see --help")?,
        password_file,
    })
}

/// Value of an option that has to be one of `known`.
fn value(
    name: &str,
    known: &[&str],
    args: &mut impl Iterator<Item = String>,
) -> Result<String, Failure> {
    if known.contains(&name) {
        return Ok(args.next().ok_or(format!("{name} needs a value"))?);
    }
    // Someone may have tried to pass a password, so only the name of an option is
    // repeated, and never the rest.
    Err(match name.split('=').next() {
        Some(option) if option.starts_with("--") => {
            format!("unknown option {option}; see --help").into()
        }
        _ => "unexpected argument; see --help".into(),
    })
}

fn open(dir: &Path) -> Result<Db, Failure> {
    let db = Db::open(dir, Options::default()).map_err(|e| match e {
        Error::Io(e) if e.kind() == io::ErrorKind::WouldBlock => {
            Failure::from("another program is using this database")
        }
        e => e.into(),
    })?;
    if db.discarded().is_some() {
        eprintln!("warning: the log had an incomplete end, which was cut; normal after a crash");
    }
    if cfg!(windows) {
        eprintln!("warning: on Windows, nobody checks who else can read the database directory");
    }
    Ok(db)
}

fn create_user(new: NewUser) -> Result<(), Failure> {
    let password = match &new.password_file {
        Some(path) => password_from_file(path)?,
        None => password_from_terminal()?,
    };
    let db = open(&new.dir)?;
    create_first_user(&db, &new.user, &password)?;
    db.close()?;
    println!("user created");
    Ok(())
}

fn password_from_terminal() -> Result<Zeroizing<String>, Failure> {
    let ask = |prompt| {
        let typed = rpassword::prompt_password(prompt).map(Zeroizing::new);
        typed.map_err(|e| format!("could not read the password from the terminal: {e}"))
    };
    let password = ask("Password: ")?;
    if *password != *ask("Repeat the password: ")? {
        return Err("the passwords are different".into());
    }
    Ok(password)
}

/// Refuses a password file that other users can read. It looks at the open file, so it
/// cannot be swapped for another one after this.
#[cfg(unix)]
fn check_private(file: &File) -> Result<(), Failure> {
    use std::os::unix::fs::PermissionsExt;
    let metadata = file.metadata();
    let metadata = metadata.map_err(|e| format!("could not check the password file: {e}"))?;
    if metadata.permissions().mode() & 0o044 == 0 {
        return Ok(());
    }
    Err("other users can read the password file; run chmod 600 on it".into())
}

/// There is no such check on Windows.
#[cfg(not(unix))]
fn check_private(_: &File) -> Result<(), Failure> {
    Ok(())
}

/// The errors never show what is in the file.
fn password_from_file(path: &Path) -> Result<Zeroizing<String>, Failure> {
    let failed = |e| format!("could not read the password file: {e}");
    // Room for a line break, and for one more byte that shows that it is too large. It
    // never grows, which would leave copies behind.
    let mut bytes = Zeroizing::new([0; MAX_PASSWORD + 3]);
    let mut file = File::open(path).map_err(failed)?;
    check_private(&file)?;
    let mut len = 0;
    while len < bytes.len() {
        match file.read(&mut bytes[len..]) {
            Ok(0) => break,
            Ok(n) => len += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(failed(e).into()),
        }
    }
    let text = str::from_utf8(&bytes[..len]).map_err(|_| "the password file is not UTF-8 text")?;
    // Some editors add this mark, and nobody would know that it is in the password.
    if text.starts_with('\u{feff}') {
        return Err("the password file starts with a byte order mark; save it without one".into());
    }
    let line = text.strip_suffix('\n').unwrap_or(text);
    let line = line.strip_suffix('\r').unwrap_or(line);
    if line.contains(['\n', '\r']) {
        return Err("the password file has more than one line".into());
    }
    Ok(Zeroizing::new(line.to_owned()))
}

fn start(arguments: Arguments) -> Result<(), Failure> {
    let db = open(&arguments.dir)?;
    for name in &arguments.namespaces {
        match db.create_namespace(name.as_bytes()) {
            Ok(_) | Err(Error::NamespaceExists) => {}
            Err(e) => return Err(e.into()),
        }
    }
    let mut settings = Settings::default();
    if cfg!(windows) {
        // Windows ends the program about 5 s after its window is closed.
        settings.stop_deadline = Duration::from_secs(3);
    }
    let runtime = tokio::runtime::Runtime::new()?;
    let db = runtime.block_on(async {
        // Before anything else, so that a signal is never missed.
        let stop = stop_signal()?;
        let server = if arguments.no_login {
            eprintln!("warning: no login; any program on this computer can use all the data");
            Server::bind_without_login(db, arguments.port, settings).await?
        } else {
            eprintln!("warning: there are no permissions yet; every user can use all the data");
            Server::bind(db, arguments.port, settings).await?
        };
        println!("listening on {}", server.local_addr()?);
        io::Result::Ok(server.run(stop).await)
    })?;
    println!("closing");
    db.close()?;
    Ok(())
}

/// Ends when the system or the user asks the program to stop.
#[cfg(unix)]
fn stop_signal() -> io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    })
}

/// Ends when the system or the user asks the program to stop.
#[cfg(windows)]
fn stop_signal() -> io::Result<impl Future<Output = ()>> {
    use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close, ctrl_shutdown};
    let (mut c, mut r#break) = (ctrl_c()?, ctrl_break()?);
    let (mut close, mut shutdown) = (ctrl_close()?, ctrl_shutdown()?);
    Ok(async move {
        tokio::select! {
            _ = c.recv() => {}
            _ = r#break.recv() => {}
            _ = close.recv() => {}
            _ = shutdown.recv() => {}
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_all(args: &str) -> Result<Command, String> {
        parse(args.split_whitespace().map(String::from)).map_err(|e| e.to_string())
    }

    #[test]
    fn login_is_only_turned_off_when_asked() {
        let expected = |no_login| {
            Ok(Command::Start(Arguments {
                dir: "x".into(),
                namespaces: vec!["a".into(), "b".into()],
                port: 5,
                no_login,
            }))
        };
        let args = "--dir x --namespace a --port 5 --namespace b";
        assert_eq!(parse_all(args), expected(false));
        assert_eq!(parse_all(&format!("{args} --no-login")), expected(true));
    }

    #[test]
    fn a_new_user_needs_a_name_and_a_directory() {
        let new = |password_file: Option<&str>| {
            Ok(Command::CreateUser(NewUser {
                dir: "x".into(),
                user: "ana".into(),
                password_file: password_file.map(PathBuf::from),
            }))
        };
        assert_eq!(parse_all("create-user --dir x --user ana"), new(None));
        let args = "create-user --user ana --password-file f --dir x";
        assert_eq!(parse_all(args), new(Some("f")));
        assert!(parse_all("create-user --dir x").is_err());
        assert!(parse_all("create-user --user ana").is_err());
    }

    #[test]
    fn mistakes_are_refused() {
        for args in [
            "",
            "--no-login",
            "--no-login --dir",
            "--no-login --dir x --port 70000",
            // There is no way to listen on another address.
            "--no-login --dir x --host 0.0.0.0",
            "--no-login --dir x extra",
            "--dir x create-user",
            "create-user --dir x --user ana --no-login",
        ] {
            assert!(parse_all(args).is_err(), "{args}");
        }
    }

    #[test]
    fn a_password_as_an_argument_is_refused_and_not_repeated() {
        for args in [
            "--password=hunter2",
            "--password hunter2",
            "hunter2",
            "-phunter2",
        ] {
            let args = format!("create-user --dir x --user ana {args}");
            let e = parse_all(&args).unwrap_err();
            assert!(!e.contains("hunter2"), "{e}");
        }
    }
}
