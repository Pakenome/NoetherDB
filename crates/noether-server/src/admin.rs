//! Text of the commands that list users, namespaces and changes.

use std::fmt::Write;
use std::time::{SystemTime, UNIX_EPOCH};

use noether_server::{Action, Change, NamespaceInfo, Rights, UserInfo};
use noether_storage::{PAGE_SIZE, Report};

const DAY: u64 = 24 * 60 * 60;
const OUTDATED: &str = "the stored password is not from the last change of it; use set-password";

/// What the operator has to know when the server starts, one line for each user.
pub(crate) fn left_out(users: &[UserInfo]) -> String {
    let mut text = String::new();
    for user in users.iter().filter(|user| !user.has_current_password) {
        let name = name(user.name.as_bytes());
        line(
            &mut text,
            format_args!("warning: {name} cannot log in: {OUTDATED}"),
        );
    }
    text
}

pub(crate) fn users(users: &[UserInfo]) -> String {
    let mut text = String::new();
    for user in users {
        let role = match user.administrator {
            true => " (server administrator)",
            false => "",
        };
        line(
            &mut text,
            format_args!("{}{role}", name(user.name.as_bytes())),
        );
        for (namespace, access) in &user.access {
            line(
                &mut text,
                format_args!("  {}: {}", name(namespace), rights(*access)),
            );
        }
        if user.access.is_empty() {
            line(&mut text, format_args!("  no access to any namespace"));
        }
        if !user.has_current_password {
            line(&mut text, format_args!("  cannot log in: {OUTDATED}"));
        }
    }
    text
}

pub(crate) fn namespaces(namespaces: &[NamespaceInfo]) -> String {
    let mut text = String::new();
    for namespace in namespaces {
        let quota = match &namespace.quota {
            Ok(None) => String::new(),
            Ok(Some(quota)) => format!(
                ": {} of {} pages of {} KiB in use",
                quota.used,
                quota.limit,
                PAGE_SIZE >> 10
            ),
            Err(_) => ": the quota is damaged; use set-quota with --no-limit, and then again \
                       with --pages"
                .into(),
        };
        line(&mut text, format_args!("{}{quota}", name(&namespace.name)));
    }
    if namespaces.is_empty() {
        line(&mut text, format_args!("no namespace yet"));
    }
    text
}

pub(crate) fn changes(changes: &[Change]) -> String {
    let mut text = String::new();
    for change in changes {
        let by = change.by.as_ref().map(|by| name(by.as_bytes()));
        let by = by.unwrap_or("local operator".into());
        let user = name(change.user.as_bytes());
        let what = match &change.action {
            Action::Grant(namespace, given) => {
                format!(
                    "granted {} on {} to {user}",
                    rights(*given),
                    name(namespace)
                )
            }
            Action::Revoke(namespace, taken) => {
                format!(
                    "revoked {} on {} from {user}",
                    rights(*taken),
                    name(namespace)
                )
            }
            Action::MakeAdministrator => format!("made {user} the server administrator"),
            Action::CreateUser => format!("created the user {user}"),
            Action::SetPassword => format!("replaced the password of {user}"),
            Action::RemoveUser => format!("removed the user {user} and every access"),
            Action::RemoveNamespace(namespace) => {
                format!("removed the namespace {} and every access", name(namespace))
            }
            Action::NamespaceRemoved(namespace) => {
                format!("finished removing the namespace {}", name(namespace))
            }
            _ => format!("another change to {user}"),
        };
        line(&mut text, format_args!("{} {by}: {what}", utc(change.when)));
    }
    text
}

/// What `verify` found in a database without damage. `keys` has the name of each namespace,
/// and `cut` how many bytes the log lost.
pub(crate) fn verified(
    report: &Report,
    keys: &[(Vec<u8>, u64)],
    users: usize,
    changes: usize,
    cut: Option<u64>,
) -> String {
    let mut text = String::new();
    for (namespace, keys) in keys {
        line(
            &mut text,
            format_args!("namespace {}: keys: {keys}", name(namespace)),
        );
    }
    if keys.is_empty() {
        line(&mut text, format_args!("no namespace yet"));
    }
    line(
        &mut text,
        format_args!("users: {users}; changes of users and access: {changes}"),
    );
    let size = PAGE_SIZE >> 10;
    line(
        &mut text,
        format_args!("pages of {size} KiB in use: {}", report.pages),
    );
    if report.leaked > 0 {
        line(
            &mut text,
            format_args!("pages that nothing uses: {}", report.leaked),
        );
    }
    if report.orphan_quotas > 0 {
        line(
            &mut text,
            format_args!("quotas without a namespace: {}", report.orphan_quotas),
        );
    }
    if report.leaked > 0 || report.orphan_quotas > 0 {
        text += "warning: these only waste space, but can also mean that damage lost the name \
                 of a namespace: see if one is missing above\n";
    }
    match cut {
        None => text += "no damage found in the pages in use\n",
        Some(bytes) => line(
            &mut text,
            format_args!(
                "warning: no damage found in the pages in use, but the end of the log was incomplete, \
                 and {bytes} bytes were cut. After a crash, that is a write that was never \
                 confirmed. It can also be damage to the last confirmed one. It is cut now, \
                 so another verify will not show it"
            ),
        ),
    }
    // Never that the copy is right: this cannot see all that can be wrong.
    text += "not checked: whether all the files are there and from the same copy; whether a copy is \
             recent; and whether it is of the right database. These can be accepted, and lack \
             confirmed writes: an older data file; an old page, right by itself, in a newer data \
             file; and, after a crash, a log without its last file, or cut exactly between two \
             writes\n";
    text
}

fn line(text: &mut String, line: std::fmt::Arguments<'_>) {
    writeln!(text, "{line}").expect("a string accepts everything");
}

/// In quotes and with special characters escaped, so that a name cannot be taken for
/// another line or for something else in it.
fn name(bytes: &[u8]) -> String {
    match str::from_utf8(bytes) {
        Ok(text) => format!("{text:?}"),
        Err(_) => format!("\"{}\"", bytes.escape_ascii()),
    }
}

fn rights(rights: Rights) -> &'static str {
    match (rights.read, rights.write) {
        (true, true) => "read and write",
        (true, false) => "read",
        (false, true) => "write",
        (false, false) => "nothing",
    }
}

/// Date and time in UTC, like `2026-12-28T09:30:00Z`.
fn utc(time: SystemTime) -> String {
    let seconds = time
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let (days, rest) = (seconds / DAY, seconds % DAY);
    // Years that start in March, so that the leap day is the last one. The calendar
    // repeats every 400 years, which are 146,097 days.
    let days = u128::from(days) + 719_468;
    let (era, day) = (days / 146_097, days % 146_097);
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let day = day - (153 * month + 2) / 5 + 1;
    let (month, next) = match month {
        0..10 => (month + 3, 0),
        _ => (month - 9, 1),
    };
    let year = era * 400 + year + next;
    let (hour, minute, second) = (rest / 3600, rest / 60 % 60, rest % 60);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn dates_are_right() {
        for (seconds, expected) in [
            (0, "1970-01-01T00:00:00Z"),
            (951_782_399, "2000-02-28T23:59:59Z"),
            (951_782_400, "2000-02-29T00:00:00Z"),
            (951_868_800, "2000-03-01T00:00:00Z"),
            (1_735_689_599, "2024-12-31T23:59:59Z"),
            (1_735_689_600, "2025-01-01T00:00:00Z"),
            (4_107_542_400, "2100-03-01T00:00:00Z"),
        ] {
            assert_eq!(utc(UNIX_EPOCH + Duration::from_secs(seconds)), expected);
        }
    }

    #[test]
    fn a_name_cannot_pretend_to_be_something_else() {
        assert_eq!(name("ação".as_bytes()), "\"ação\"");
        assert_eq!(name(b"a\nb\" \x1b[2J"), r#""a\nb\" \u{1b}[2J""#);
        assert_eq!(name(b"\xff\n"), r#""\xff\n""#);
    }
}
