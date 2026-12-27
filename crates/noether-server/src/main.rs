//! Starts the server.
//!
//! ```text
//! cargo run --release -p noether-server -- --dir data --namespace app --no-login
//! ```

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;
use std::{env, io};

use noether_server::{Server, Settings};
use noether_storage::{Db, Error, Options};

const DEFAULT_PORT: u16 = 18820;

const HELP: &str = "\
NoetherDB server. It only accepts connections from this computer.

  --dir PATH         directory of the database, created if it does not exist
  --namespace NAME   creates this namespace if it does not exist; can be repeated
  --port N           port on 127.0.0.1 [18820]
  --no-login         required, because there is no login yet: any program on this
                     computer will be able to read and write all the data";

type Failure = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, PartialEq)]
struct Arguments {
    dir: PathBuf,
    namespaces: Vec<String>,
    port: u16,
}

fn main() -> ExitCode {
    if env::args().any(|arg| arg == "--help") {
        println!("{HELP}");
        return ExitCode::SUCCESS;
    }
    match parse(env::args().skip(1)).and_then(start) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn parse(mut args: impl Iterator<Item = String>) -> Result<Arguments, Failure> {
    let (mut dir, mut no_login) = (None, false);
    let mut namespaces = Vec::new();
    let mut port = DEFAULT_PORT;
    while let Some(name) = args.next() {
        if name == "--no-login" {
            no_login = true;
            continue;
        }
        if !["--dir", "--namespace", "--port"].contains(&&name[..]) {
            return Err(format!("unknown option {name}; see --help").into());
        }
        let value = args.next().ok_or(format!("{name} needs a value"))?;
        match &name[..] {
            "--dir" => dir = Some(value.into()),
            "--namespace" => namespaces.push(value),
            _ => port = value.parse().map_err(|_| "--port needs a port number")?,
        }
    }
    let dir = dir.ok_or("--dir is missing; see --help")?;
    if !no_login {
        return Err(
            "there is no login yet, so any program on this computer would be \
                    able to read and write all the data; to accept that, use --no-login"
                .into(),
        );
    }
    Ok(Arguments {
        dir,
        namespaces,
        port,
    })
}

fn start(arguments: Arguments) -> Result<(), Failure> {
    let db = Db::open(&arguments.dir, Options::default()).map_err(|e| match e {
        Error::Io(e) if e.kind() == io::ErrorKind::WouldBlock => {
            Failure::from("another program is using this database")
        }
        e => e.into(),
    })?;
    if db.discarded().is_some() {
        eprintln!("warning: the log had an incomplete end, which was cut; normal after a crash");
    }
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
        let server = Server::bind_without_login(db, arguments.port, settings).await?;
        eprintln!("warning: no login; any program on this computer can use all the data");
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

    fn parse_all(args: &str) -> Result<Arguments, String> {
        parse(args.split_whitespace().map(String::from)).map_err(|e| e.to_string())
    }

    #[test]
    fn it_does_not_start_without_accepting_that_there_is_no_login() {
        assert!(parse_all("--dir x").unwrap_err().contains("--no-login"));
        let expected = Arguments {
            dir: "x".into(),
            namespaces: vec!["a".into(), "b".into()],
            port: 5,
        };
        let args = "--dir x --no-login --namespace a --port 5 --namespace b";
        assert_eq!(parse_all(args), Ok(expected));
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
        ] {
            assert!(parse_all(args).is_err(), "{args}");
        }
    }
}
