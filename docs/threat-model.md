# NoetherDB threat model

**English** · [Português](threat-model.pt-BR.md)

Status: **proposal under review**. The defenses below are phase 1 requirements. Only those of the WAL, the storage, the protocol, the connection limits, the login, and the permissions to read and write are implemented, except for the parts still missing in the [storage](design.md#storage-parts-still-missing) and in the [server](design.md#server-parts-still-missing). With `--no-login`, there are no permissions: every program on the computer can read and write all the data. The decisions cited (D1 to D16) are in [design.md](design.md).

## What we protect

1. **Confidentiality** of keys, values, and credentials.
2. **Integrity** of the data: only those with permission can change it, and accidental corruption is detected.
3. **Durability** of acknowledged writes.
4. **Availability** in the face of faulty or abusive clients, within the limits described here.

Key names are treated as sensitive data, just like values.

## Trust boundaries

- **Network and server:** every byte received is hostile, even after authentication.
- **Authenticated user and namespaces:** authenticating does not grant access to anything by itself.
- **Server and disk:** disk contents may be corrupted by accident, but are not treated as tampered with by an attacker.
- **Operator and server administrator:** they are trusted. Separating administration from reading data prevents accidents and leaves a record, but does not stop a malicious administrator (D13).

## Who we protect against

| Actor | Capability |
| --- | --- |
| Network observer | Reads and alters traffic |
| Anonymous client | Opens connections and sends any sequence of bytes |
| Authenticated user | Tries to exceed their permissions or exhaust resources |
| Another user on the same machine | Reaches `127.0.0.1` and tries to read the files |
| Compromised dependency | Enters the project through the supply chain |

## Threats and defenses

| Threat | Planned defense | Remaining risk |
| --- | --- | --- |
| Traffic interception | TLS required outside localhost (D12) | The client must validate the certificate |
| Accidental network exposure | Only `127.0.0.1` by default; explicit flag and TLS for the rest (D12) | A proxy or tunnel created by the operator bypasses this |
| Default credential | None exists; creating one is mandatory (D12) | Weak password chosen by the operator |
| Password brute force | Argon2id and increasing delay per user and IP (D13); connection cap per IP (D11) | Attack distributed across many IPs |
| Username discovery | Same error and same work for a nonexistent user (D13) | Small timing differences |
| Access to another namespace | Deny by default, single check, and separate trees (D2, D13) | Permission granted by mistake; an older version of the server, or the whole database going back to an older state (D13) |
| Malicious frame | Limits before allocation, parser without `unsafe`, fuzzing (D11, D15) | Flaws not yet found |
| Memory or CPU exhaustion | Bounded queues, connections, and Argon2 verifications (D10, D11, D13) | Volumetric denial of service |
| Fake logins to block legitimate ones | Cap on verifications per IP and a dedicated login queue (D13) | On localhost everyone shares the same IP, so a local user can delay logins. By failing on purpose with the name of someone else, they can block the logins of that person while the attack lasts. To be rethought before accepting connections from outside |
| One user fills the whole queue | Maximum queue share per user (D10) | Several accounts combined |
| Full disk | Quota per namespace, WAL cap, and space reserve (D2, D9) | Namespace without a quota; other programs that use up the reserve, which stops the database |
| Fake server on localhost | Optional local TLS; the client does not send a password without TLS by default (D12) | Those who accept going without TLS remain exposed, and today there is no other way: a program that takes the port while the server is stopped receives the passwords, and a forwarded port, as in an SSH tunnel, can take them out of the computer |
| Malicious answer to a client | Limits before allocation, and every answer compared with its request (D11) | False values, and confirmations of writes that were not made |
| Another user reads the data directory | Owner-only access, checked at startup (D12) | No check on Windows in phase 1 |
| Administrator abuses the role | Permission changes recorded (D13) | The record does not withstand someone who controls the machine. Today every change is by the local operator, so it does not tell which person did it |
| Discovery of keys or namespaces by someone who cannot read | `delete` does not report whether the key existed; same error for a nonexistent or denied namespace (D11) | Timing differences |
| Slow or idle connections | Login, read, write, and idle deadlines (D11) | Shared IPs may hit the limit together |
| Abusive scan | Required `limit`, with a maximum (D11) | Many valid scans still consume I/O |
| Leak through logs | Sensitive types without a `Debug` that shows them; metadata only (D14) | Sizes and times reveal usage patterns |
| Secret left in memory | `zeroize` (D14) | Swap, dumps, and copies made by the operating system |
| Accidental disk corruption | CRC32 on pages and WAL; refusal to start (D1, D8) | Cases CRC32 does not detect; corruption in the last WAL batch loses that batch, or the last ones if all their headers are damaged, with a warning; a deleted end of the WAL may go unnoticed (D8) |
| Vulnerable dependency | `Cargo.lock`, `cargo audit`, `cargo deny` | Flaw not yet disclosed |

CRC32 detects **accidents**, not attacks. Anyone who can write to the file can also recompute the checksum.

## Out of scope for phase 1

- **Attacker with access to the files or the disk.** Data is not encrypted until phase 2. Until then, use the system's disk encryption and restrict the permissions of the data directory.
- **Malicious machine administrator** or compromised operating system.
- **Capture of local traffic.** TLS is not required on `127.0.0.1`. Anyone able to capture loopback traffic already has elevated privileges. Impersonating the server requires no privilege, which is why it is in the table above.
- **Volumetric denial of service**, which must be handled in the network.
- **Hardware side channels**, such as cache attacks.
- **Tamper-proof auditing** and protection against restoring an old copy of the files.

## Verifiable rules

Each rule needs a test that fails if the rule stops holding. Rules 2 and 3 are about parts that do not exist yet: today only the operator of the computer gives and takes away access, and there is no flag to listen outside localhost.

1. A user without permission receives an error on every operation, and no data is read or changed.
2. Granting, revoking, or creating any access requires the corresponding administration role and leaves a record.
3. The server does not start outside localhost without the explicit flag and without TLS.
4. The server does not start without a credential, except with `--no-login`, nor, on Linux and macOS, with a data directory open to other users.
5. A frame above the limit is rejected before allocation; a key or value above the limit, before the copy.
6. An empty key and a scan without `limit` are rejected.
7. A full disk or a full queue returns an error, without losing acknowledged data.
8. Keys, values, and credentials do not appear in logs or in error messages.

## Review

This document must be reviewed whenever a trust boundary, the protocol, authentication, or the on-disk format changes.
