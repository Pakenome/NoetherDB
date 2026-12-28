//! Starts the server, or manages users and namespaces while it is stopped.
//!
//! ```text
//! cargo run --release -p noether-server -- create-user --dir data --user ana
//! cargo run --release -p noether-server -- create-namespace --dir data --namespace app
//! cargo run --release -p noether-server -- grant --dir data --user ana --namespace app --read
//! cargo run --release -p noether-server -- --dir data
//! ```

mod admin;

use std::fs::{self, File};
use std::io::Read;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;
use std::{env, io};

use noether_server::protocol::MAX_PASSWORD;
use noether_server::{
    Rights, Server, Settings, UserError, create_namespace, create_user, describe_namespaces, grant,
    list_changes, list_namespaces, list_users, remove_namespace, remove_user, revoke, set_password,
    set_quota,
};
use noether_storage::{Db, Error, MAX_SCAN, Options};
use zeroize::Zeroizing;

const DEFAULT_PORT: u16 = 18820;
/// Exit code of `verify` when the pages are right, but the end of the log was cut.
const CUT_LOG: u8 = 2;

const HELP: &str = "\
NoetherDB server. It only accepts connections from this computer.

Start the server:
  --dir PATH            directory of the database, created if it does not exist
  --namespace NAME      creates this namespace if it does not exist; can be repeated
  --port N              port on 127.0.0.1 [18820]
  --no-login            accepts requests without login: any program on this computer
                        will be able to read and write all the data

The other commands need the server to be stopped, and all of them need --dir.

create-user             creates a user, who starts without access to anything
set-password            replaces the password of a user
  --user NAME           name of the user
  --password-file PATH  reads the password from the only line of this file; without
                        it, asks for the password in the terminal. On Linux and
                        macOS, only its owner can have permission to read it

remove-user             removes a user and every access that the user had
  --user NAME           name of the user, who is not the server administrator

create-namespace        creates an empty namespace, that no user can reach yet
  --namespace NAME      a name that does not exist yet

remove-namespace        removes a namespace with ALL THE DATA in it, and every access
                        to it. There is no way back
  --namespace NAME      a namespace that exists
  --confirm NAME        the same name again

set-quota               limits the space of a namespace, or takes the limit away. The
                        first limit reads most of the namespace to count its pages, which
                        can take long. A limit below what is in use removes nothing
  --namespace NAME      a namespace that exists
  --pages N             how many pages of 4 KiB it can use; an empty one uses one page
  --no-limit            in place of --pages, takes the limit away

grant                   lets a user do more in a namespace
revoke                  takes that away
  --user NAME           name of the user
  --namespace NAME      a namespace that exists
  --read                reading values and ranges
  --write               inserting, replacing and removing values

list-users              shows every user and what each one can do
list-namespaces         shows the name of every namespace, and the quota of the ones that
                        have one, with the pages in use
list-changes            shows every change of users and access, from the oldest

verify                  checks every page of a database, such as a copy, and shows its
                        namespaces and how many keys each one has. It never creates a
                        database, but opening one recovers its log, which changes the
                        files, even if it refuses the database later: always check a
                        copy. So it refuses one with links to other files, but on
                        Windows it does not see hard links. It cannot tell whether a
                        copy is recent, nor always whether its files are whole, all
                        there and from the same copy. The exit code is 0 if no damage
                        was found, 2 if the end of the log was incomplete and was
                        cut, and 1 for anything else";

const NO_DATABASE: &str = "there is no database in this directory, or part of it is missing";

type Failure = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, PartialEq)]
enum Command {
    Start(Arguments),
    CreateUser(Credential),
    SetPassword(Credential),
    RemoveUser(OneUser),
    CreateNamespace(NewNamespace),
    RemoveNamespace(NamespaceRemoval),
    SetQuota(NewQuota),
    Grant(AccessChange),
    Revoke(AccessChange),
    ListUsers(PathBuf),
    ListNamespaces(PathBuf),
    ListChanges(PathBuf),
    Verify(PathBuf),
}

#[derive(Debug, PartialEq)]
struct OneUser {
    dir: PathBuf,
    name: String,
}

#[derive(Debug, PartialEq)]
struct NewNamespace {
    dir: PathBuf,
    name: String,
}

#[derive(Debug, PartialEq)]
struct NamespaceRemoval {
    dir: PathBuf,
    name: String,
}

#[derive(Debug, PartialEq)]
struct NewQuota {
    dir: PathBuf,
    name: String,
    /// `None` takes the limit away.
    pages: Option<u64>,
}

#[derive(Debug, PartialEq)]
struct Arguments {
    dir: PathBuf,
    namespaces: Vec<String>,
    port: u16,
    no_login: bool,
}

#[derive(Debug, PartialEq)]
struct Credential {
    dir: PathBuf,
    user: String,
    password_file: Option<PathBuf>,
}

#[derive(Debug, PartialEq)]
struct AccessChange {
    dir: PathBuf,
    user: String,
    namespace: String,
    rights: Rights,
}

fn main() -> ExitCode {
    if env::args().any(|arg| arg == "--help") {
        println!("{HELP}");
        return ExitCode::SUCCESS;
    }
    let mut success = ExitCode::SUCCESS;
    let result = parse(env::args().skip(1)).and_then(|command| match command {
        Command::Start(arguments) => start(arguments),
        Command::CreateUser(new) => {
            save_password(new, true, create_user)?;
            println!("user created, without access to any namespace yet; see grant in --help");
            Ok(())
        }
        Command::SetPassword(new) => {
            save_password(new, false, set_password)?;
            println!("password replaced");
            Ok(())
        }
        Command::RemoveUser(user) => {
            let db = open_existing(&user.dir)?;
            with(db, |db| remove_user(db, &user.name))?;
            println!("user removed, with every access");
            Ok(())
        }
        Command::CreateNamespace(new) => {
            let db = open_existing(&new.dir)?;
            with(db, |db| create_namespace(db, new.name.as_bytes()))?;
            println!("namespace created, and no user can reach it yet; see grant in --help");
            Ok(())
        }
        Command::RemoveNamespace(old) => {
            let db = open_existing(&old.dir)?;
            with(db, |db| remove_namespace(db, old.name.as_bytes()))?;
            println!(
                "namespace removed, with every access; its space is freed while the server runs"
            );
            Ok(())
        }
        Command::SetQuota(new) => {
            let db = open_existing(&new.dir)?;
            with(db, |db| set_quota(db, new.name.as_bytes(), new.pages))?;
            match new.pages {
                Some(_) => println!("quota set; list-namespaces shows how much is in use"),
                None => println!("the namespace has no quota"),
            }
            Ok(())
        }
        Command::Grant(change) => change_access(change, grant),
        Command::Revoke(change) => change_access(change, revoke),
        Command::ListUsers(dir) => list(&dir, |db| Ok(admin::users(&list_users(db)?))),
        Command::ListNamespaces(dir) => {
            list(&dir, |db| Ok(admin::namespaces(&describe_namespaces(db)?)))
        }
        Command::ListChanges(dir) => list(&dir, |db| Ok(admin::changes(&list_changes(db)?))),
        Command::Verify(dir) => {
            if verify(&dir)? {
                success = ExitCode::from(CUT_LOG);
            }
            Ok(())
        }
    });
    match result {
        Ok(()) => success,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn parse(args: impl Iterator<Item = String>) -> Result<Command, Failure> {
    let mut args = args.peekable();
    let command = args.next_if(|arg| !arg.starts_with("--"));
    match command.as_deref() {
        None => parse_start(args).map(Command::Start),
        Some("create-user") => parse_credential(args).map(Command::CreateUser),
        Some("set-password") => parse_credential(args).map(Command::SetPassword),
        Some("remove-user") => {
            let (dir, name) = parse_name(args, "--user")?;
            Ok(Command::RemoveUser(OneUser { dir, name }))
        }
        Some("create-namespace") => {
            let (dir, name) = parse_name(args, "--namespace")?;
            Ok(Command::CreateNamespace(NewNamespace { dir, name }))
        }
        Some("remove-namespace") => parse_removal(args).map(Command::RemoveNamespace),
        Some("set-quota") => parse_quota(args).map(Command::SetQuota),
        Some("grant") => parse_access_change(args).map(Command::Grant),
        Some("revoke") => parse_access_change(args).map(Command::Revoke),
        Some("list-users") => parse_dir(args).map(Command::ListUsers),
        Some("list-namespaces") => parse_dir(args).map(Command::ListNamespaces),
        Some("list-changes") => parse_dir(args).map(Command::ListChanges),
        Some("verify") => parse_dir(args).map(Command::Verify),
        // Not repeated, as in `value`.
        Some(_) => Err("unknown command; see --help".into()),
    }
}

fn parse_start(mut args: impl Iterator<Item = String>) -> Result<Arguments, Failure> {
    let mut seen = Vec::new();
    let (mut dir, mut no_login) = (None, false);
    let mut namespaces = Vec::new();
    let mut port = DEFAULT_PORT;
    while let Some(name) = option(&mut args, &mut seen, &["--namespace"])? {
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

fn parse_credential(mut args: impl Iterator<Item = String>) -> Result<Credential, Failure> {
    let mut seen = Vec::new();
    let (mut dir, mut user, mut password_file) = (None, None, None);
    while let Some(name) = option(&mut args, &mut seen, &[])? {
        let value = value(&name, &["--dir", "--user", "--password-file"], &mut args)?;
        match &name[..] {
            "--dir" => dir = Some(value.into()),
            "--user" => user = Some(value),
            _ => password_file = Some(value.into()),
        }
    }
    Ok(Credential {
        dir: dir.ok_or("--dir is missing; see --help")?,
        user: user.ok_or("--user is missing; see --help")?,
        password_file,
    })
}

/// The directory and the only other option of a command.
fn parse_name(
    mut args: impl Iterator<Item = String>,
    other: &str,
) -> Result<(PathBuf, String), Failure> {
    let mut seen = Vec::new();
    let (mut dir, mut other_value) = (None, None);
    while let Some(name) = option(&mut args, &mut seen, &[])? {
        let value = value(&name, &["--dir", other], &mut args)?;
        match &name[..] {
            "--dir" => dir = Some(value.into()),
            _ => other_value = Some(value),
        }
    }
    Ok((
        dir.ok_or("--dir is missing; see --help")?,
        other_value.ok_or(format!("{other} is missing; see --help"))?,
    ))
}

fn parse_removal(mut args: impl Iterator<Item = String>) -> Result<NamespaceRemoval, Failure> {
    let mut seen = Vec::new();
    let (mut dir, mut namespace, mut confirm) = (None, None, None);
    while let Some(name) = option(&mut args, &mut seen, &[])? {
        let value = value(&name, &["--dir", "--namespace", "--confirm"], &mut args)?;
        match &name[..] {
            "--dir" => dir = Some(value.into()),
            "--namespace" => namespace = Some(value),
            _ => confirm = Some(value),
        }
    }
    let name = namespace.ok_or("--namespace is missing; see --help")?;
    if confirm.as_ref() != Some(&name) {
        return Err(
            "this deletes all the data of the namespace, with no way back; \
                    to confirm, repeat its name in --confirm"
                .into(),
        );
    }
    Ok(NamespaceRemoval {
        dir: dir.ok_or("--dir is missing; see --help")?,
        name,
    })
}

fn parse_quota(mut args: impl Iterator<Item = String>) -> Result<NewQuota, Failure> {
    let mut seen = Vec::new();
    let (mut dir, mut namespace, mut pages, mut no_limit) = (None, None, None, false);
    while let Some(name) = option(&mut args, &mut seen, &[])? {
        if name == "--no-limit" {
            no_limit = true;
            continue;
        }
        let value = value(&name, &["--dir", "--namespace", "--pages"], &mut args)?;
        match &name[..] {
            "--dir" => dir = Some(value.into()),
            "--namespace" => namespace = Some(value),
            _ => {
                let n = value.parse().ok().filter(|n| *n > 0);
                pages = Some(n.ok_or("--pages needs a number above zero")?);
            }
        }
    }
    if pages.is_some() == no_limit {
        return Err("either --pages or --no-limit is needed, and not both; see --help".into());
    }
    Ok(NewQuota {
        dir: dir.ok_or("--dir is missing; see --help")?,
        name: namespace.ok_or("--namespace is missing; see --help")?,
        pages,
    })
}

fn parse_access_change(mut args: impl Iterator<Item = String>) -> Result<AccessChange, Failure> {
    let mut seen = Vec::new();
    let (mut dir, mut user, mut namespace) = (None, None, None);
    let mut rights = Rights::default();
    while let Some(name) = option(&mut args, &mut seen, &[])? {
        match &name[..] {
            "--read" => rights.read = true,
            "--write" => rights.write = true,
            _ => {
                let value = value(&name, &["--dir", "--user", "--namespace"], &mut args)?;
                match &name[..] {
                    "--dir" => dir = Some(value.into()),
                    "--user" => user = Some(value),
                    _ => namespace = Some(value),
                }
            }
        }
    }
    if rights.is_empty() {
        return Err("--read, --write or both are missing; see --help".into());
    }
    Ok(AccessChange {
        dir: dir.ok_or("--dir is missing; see --help")?,
        user: user.ok_or("--user is missing; see --help")?,
        namespace: namespace.ok_or("--namespace is missing; see --help")?,
        rights,
    })
}

fn parse_dir(mut args: impl Iterator<Item = String>) -> Result<PathBuf, Failure> {
    let mut seen = Vec::new();
    let mut dir = None;
    while let Some(name) = option(&mut args, &mut seen, &[])? {
        dir = Some(value(&name, &["--dir"], &mut args)?.into());
    }
    Ok(dir.ok_or("--dir is missing; see --help")?)
}

/// The next option. Only the ones in `repeatable` can come again: with any other, one of
/// the values would be left out without notice.
fn option(
    args: &mut impl Iterator<Item = String>,
    seen: &mut Vec<String>,
    repeatable: &[&str],
) -> Result<Option<String>, Failure> {
    let Some(name) = args.next() else {
        return Ok(None);
    };
    // One that was seen is known, so it is not a password.
    if seen.contains(&name) && !repeatable.contains(&&name[..]) {
        return Err(format!("{name} can only be given once").into());
    }
    seen.push(name.clone());
    Ok(Some(name))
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
        Error::InUse => Failure::from("another program is using this database"),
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

/// Opens a database for a command that makes no sense in a new one, which would be
/// created by mistake.
fn open_existing(dir: &Path) -> Result<Db, Failure> {
    match is_there(dir) {
        true => open(dir),
        false => Err(NO_DATABASE.into()),
    }
}

/// Whether the files of a database are there. It only looks.
fn is_there(dir: &Path) -> bool {
    // An interrupted creation can leave an empty control file.
    let control = fs::metadata(dir.join("control"));
    let started = control.is_ok_and(|file| file.is_file() && file.len() > 0);
    started && dir.join("data").is_file() && dir.join("wal").is_dir()
}

/// Closes the database whether `run` works or not, so that the next opening is fast.
fn with<T>(db: Db, run: impl FnOnce(&Db) -> Result<T, UserError>) -> Result<T, Failure> {
    let result = run(&db);
    let closed = db.close();
    let value = result?;
    closed?;
    Ok(value)
}

fn save_password(
    new: Credential,
    can_create: bool,
    save: fn(&Db, &str, &str) -> Result<(), UserError>,
) -> Result<(), Failure> {
    let password = match &new.password_file {
        Some(path) => password_from_file(path)?,
        None => password_from_terminal()?,
    };
    let db = match can_create {
        true => open(&new.dir)?,
        false => open_existing(&new.dir)?,
    };
    with(db, |db| save(db, &new.user, &password))
}

fn change_access(
    change: AccessChange,
    apply: fn(&Db, &str, &[u8], Rights) -> Result<bool, UserError>,
) -> Result<(), Failure> {
    let db = open_existing(&change.dir)?;
    let (user, namespace) = (&change.user, change.namespace.as_bytes());
    let changed = with(db, |db| apply(db, user, namespace, change.rights))?;
    println!(
        "{}",
        if changed {
            "access changed"
        } else {
            "nothing to change"
        }
    );
    Ok(())
}

fn list(dir: &Path, text: fn(&Db) -> Result<String, UserError>) -> Result<(), Failure> {
    print!("{}", with(open_existing(dir)?, text)?);
    Ok(())
}

/// Checks a whole database. Returns whether the end of the log was cut.
fn verify(dir: &Path) -> Result<bool, Failure> {
    refuse_links(dir)?;
    // With an unusable control file and nothing in the log, the storage takes the
    // directory for one where the creation of a database was interrupted, and would start
    // it again.
    if !is_there(dir) || !has_log(dir)? {
        return Err(NO_DATABASE.into());
    }
    println!(
        "opening it recovers the log, if needed, and changes the files, even if the database is \
         refused later: always check a copy"
    );
    let mut db = open(dir)?;
    // After an error, the database is not closed as if it were right: the log stays.
    let report = db.verify()?;
    let mut keys = Vec::new();
    for name in list_namespaces(&db)? {
        let count = count_keys(&db, &name)?;
        keys.push((name, count));
    }
    // They have records of their own, with versions that the storage does not know.
    let (users, changes) = (list_users(&db)?.len(), list_changes(&db)?.len());
    let cut = db.discarded().map(|cut| cut.bytes);
    db.close()?;
    print!("{}", admin::verified(&report, &keys, users, changes, cut));
    Ok(cut.is_some())
}

/// Opening a database changes its files. If one of them is a link, as a copy can have, that
/// would change the original. `dir` itself can be a link. It only looks.
///
/// Someone who can write in the directory can still replace a file after this.
fn refuse_links(dir: &Path) -> Result<(), Failure> {
    let failed = |e: io::Error| format!("could not look for links: {}", e.kind());
    let mut names: Vec<_> = ["wal", "control", "data", "lock"].map(PathBuf::from).into();
    let mut next = 0;
    while let Some(name) = names.get(next).cloned() {
        next += 1;
        let file = match fs::symlink_metadata(dir.join(&name)) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(failed(e).into()),
        };
        // Also true for a junction of Windows.
        if file.is_symlink() {
            return Err(format!(
                "{name:?} is a link, and checking would change what it points to: copy the \
                 contents, not the link"
            )
            .into());
        }
        if has_other_names(&file) {
            return Err(format!(
                "{name:?} is a hard link, and checking would change the same file in another \
                 place, such as the original: make a copy without hard links"
            )
            .into());
        }
        if name == Path::new("wal") && file.is_dir() {
            for entry in fs::read_dir(dir.join("wal")).map_err(failed)? {
                names.push(name.join(entry.map_err(failed)?.file_name()));
            }
        }
    }
    Ok(())
}

#[cfg(unix)]
fn has_other_names(file: &fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    // A directory always has more than one.
    !file.is_dir() && file.nlink() > 1
}

/// The standard library does not show it on Windows. The documentation says so.
#[cfg(not(unix))]
fn has_other_names(_: &fs::Metadata) -> bool {
    false
}

/// Whether there is anything in the log. It only looks.
///
/// The storage ignores a file of the log with another name, such as the ones that Windows
/// gives to copies. The database could then open without what is in it, so it is refused.
fn has_log(dir: &Path) -> Result<bool, Failure> {
    let failed = |e: io::Error| format!("could not look at the log: {}", e.kind());
    let mut found = false;
    for entry in fs::read_dir(dir.join("wal")).map_err(failed)? {
        let entry = entry.map_err(failed)?;
        let name = entry.file_name();
        if !name
            .to_ascii_lowercase()
            .to_string_lossy()
            .ends_with(".wal")
        {
            continue;
        }
        if !name.to_str().is_some_and(is_segment) {
            let name = Path::new("wal").join(name);
            return Err(format!(
                "{name:?} does not have the name of a file of the log: copy the database again, \
                 without changing the names"
            )
            .into());
        }
        found |= entry.metadata().map_err(failed)?.len() > 0;
    }
    Ok(found)
}

/// The names that the log gives: its number, which starts at 1, with 16 digits.
fn is_segment(name: &str) -> bool {
    let number = name.strip_suffix(".wal").unwrap_or_default();
    let digit = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
    number.len() == 16 && number.bytes().all(digit) && number.bytes().any(|b| b != b'0')
}

fn count_keys(db: &Db, name: &[u8]) -> Result<u64, Failure> {
    let namespace = db.namespace(name)?.ok_or(Error::NamespaceRemoved)?;
    let (mut count, mut last) = (0, None);
    loop {
        let start = last
            .as_ref()
            .map_or(Bound::Unbounded, |key: &Vec<u8>| Bound::Excluded(&key[..]));
        let scan = namespace.range_scan(start, Bound::Unbounded, MAX_SCAN, 1 << 20)?;
        count += scan.items.len() as u64;
        match scan.items.into_iter().next_back() {
            Some((key, _)) if scan.more => last = Some(key),
            _ => return Ok(count),
        }
    }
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
        match create_namespace(&db, name.as_bytes()) {
            Ok(()) | Err(UserError::Storage(Error::NamespaceExists)) => {}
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
            // Databases from before permissions start like this.
            if let Ok(users) = list_users(&db) {
                eprint!("{}", admin::left_out(&users));
                if !users.is_empty() && users.iter().all(|user| user.access.is_empty()) {
                    eprintln!(
                        "warning: no user can read or write anything yet; see grant in --help"
                    );
                }
            }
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
            Ok(Command::CreateUser(Credential {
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
            "create-users --dir x --user ana",
            "list-users",
            "list-users --dir x --user ana",
            "list-changes --dir x extra",
            "verify",
            "verify --dir x --user ana",
            "list-namespaces",
            "list-namespaces --dir x --namespace app",
            "set-password --dir x",
            "create-namespace --dir x",
            "remove-user --dir x",
            "remove-namespace --dir x --namespace app",
            "remove-namespace --dir x --namespace app --confirm",
            "remove-namespace --dir x --namespace app --confirm App",
            "remove-namespace --dir x --confirm app",
            "remove-namespace --namespace app --confirm app",
            "remove-namespace --dir x app --confirm app",
            "set-quota --dir x --namespace app",
            "set-quota --dir x --namespace app --pages",
            "set-quota --dir x --namespace app --pages 0",
            "set-quota --dir x --namespace app --pages -1",
            "set-quota --dir x --namespace app --pages 1.5",
            "set-quota --dir x --namespace app --pages 4KiB",
            "set-quota --dir x --namespace app --pages 18446744073709551616",
            "set-quota --dir x --namespace app --pages 5 --no-limit",
            "set-quota --dir x --namespace app --no-limit 5",
            "set-quota --dir x --pages 5",
            "set-quota --namespace app --pages 5",
            "remove-user --user ana",
            "remove-user --dir x --user ana --namespace app",
            "create-namespace --namespace app",
            "create-namespace --dir x --namespace app --user ana",
            "create-namespace --dir x app",
            "grant --dir x --user ana --namespace app",
            "grant --dir x --user ana --read",
            "grant --dir x --namespace app --read",
            "grant --user ana --namespace app --read",
            "grant --dir x --user ana --namespace a --namespace b --read",
            "revoke --dir x --user ana --namespace app",
            "revoke --dir x --user ana --namespace app --admin",
            "create-user --dir x --user ana --no-login",
        ] {
            assert!(parse_all(args).is_err(), "{args}");
        }
    }

    #[test]
    fn repeated_options_are_refused() {
        for (args, options) in [
            (
                "--no-login --port 5 --dir x",
                &["--no-login", "--port 5", "--dir x"][..],
            ),
            (
                "create-user --user a --password-file f --dir x",
                &["--user a", "--user b", "--password-file f", "--dir y"],
            ),
            (
                "set-password --user a --password-file f --dir x",
                &["--user a", "--user b", "--password-file f", "--dir y"],
            ),
            (
                "grant --user a --namespace n --read --write --dir x",
                &[
                    "--user a",
                    "--user b",
                    "--namespace m",
                    "--read",
                    "--write",
                    "--dir y",
                ],
            ),
            (
                "revoke --user a --namespace n --read --write --dir x",
                &[
                    "--user a",
                    "--user b",
                    "--namespace m",
                    "--read",
                    "--write",
                    "--dir y",
                ],
            ),
            (
                "remove-user --user a --dir x",
                &["--user a", "--user b", "--dir y"],
            ),
            (
                "create-namespace --namespace n --dir x",
                &["--namespace n", "--namespace m", "--dir y"],
            ),
            (
                "remove-namespace --namespace n --confirm n --dir x",
                &["--namespace m", "--confirm n", "--confirm m", "--dir y"],
            ),
            (
                "set-quota --namespace n --pages 5 --dir x",
                &["--namespace m", "--pages 5", "--pages 6", "--dir y"],
            ),
            (
                "set-quota --namespace n --no-limit --dir x",
                &["--namespace m", "--no-limit", "--dir y"],
            ),
            ("list-users --dir x", &["--dir x", "--dir y"]),
            ("list-namespaces --dir x", &["--dir x", "--dir y"]),
            ("list-changes --dir x", &["--dir x", "--dir y"]),
        ] {
            assert!(parse_all(args).is_ok(), "{args}");
            for option in options {
                let e = parse_all(&format!("{args} {option}")).unwrap_err();
                assert!(
                    e.ends_with("can only be given once"),
                    "{args} {option}: {e}"
                );
            }
        }
    }

    #[test]
    fn a_quota_has_a_number_or_no_limit() {
        for (args, pages) in [
            ("--pages 1", Some(1)),
            ("--pages 18446744073709551615", Some(u64::MAX)),
            ("--no-limit", None),
        ] {
            let quota = NewQuota {
                dir: "x".into(),
                name: "app".into(),
                pages,
            };
            let args = format!("set-quota --dir x {args} --namespace app");
            assert_eq!(parse_all(&args), Ok(Command::SetQuota(quota)));
        }
    }

    #[test]
    fn access_changes_name_every_right() {
        for (args, read, write) in [
            ("--read", true, false),
            ("--write", false, true),
            ("--write --read", true, true),
        ] {
            let change = || AccessChange {
                dir: "x".into(),
                user: "ana".into(),
                namespace: "app".into(),
                rights: Rights { read, write },
            };
            let args = format!("--dir x --user ana {args} --namespace app");
            let grant = parse_all(&format!("grant {args}"));
            assert_eq!(grant, Ok(Command::Grant(change())));
            let revoke = parse_all(&format!("revoke {args}"));
            assert_eq!(revoke, Ok(Command::Revoke(change())));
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
            for command in ["create-user", "set-password"] {
                let args = format!("{command} --dir x --user ana {args}");
                let e = parse_all(&args).unwrap_err();
                assert!(!e.contains("hunter2"), "{e}");
            }
            let e = parse_all(args).unwrap_err();
            assert!(!e.contains("hunter2"), "{e}");
        }
    }
}
