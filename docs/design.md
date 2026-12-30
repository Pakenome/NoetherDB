# NoetherDB design

**English** · [Português](design.pt-BR.md)

Status: **proposal under review**. The WAL and the storage (D1 to D9, and the disk interface of D16) are implemented, except for the [parts listed below](#storage-parts-still-missing). The server answers requests (D10, D11), with login and permissions per namespace (part of D13), but only on the same computer: see [what is missing](#server-parts-still-missing).

NoetherDB is an ordered key-value database focused on low p99 latency under high concurrency, with security built in from the start. The [threat model](threat-model.md) complements this document.

## Phase 1 scope

| Operation | Behavior |
| --- | --- |
| `get(key)` | Returns the value or "not found" |
| `put(key, value)` | Inserts or replaces |
| `delete(key)` | Removes; the response is the same if the key did not exist |
| `range_scan(start, end, limit)` | Range in byte order; `limit` is required |

Keys and values are uninterpreted bytes. An empty key is invalid.

Rules for `range_scan`:

- `start` and `end` are optional. Without `start`, it begins at the first key; without `end`, it runs to the last.
- Each bound states whether it includes or excludes its own key. There is no default.
- A `limit` of zero or above the maximum is an error. An empty or inverted range returns an empty list.

`delete` does not report whether the key existed, because that would reveal data to someone who only has write permission.

Out of scope: SQL, replication, multi-operation transactions, encryption at rest (phase 2), and KMS integration.

## Overview

```text
client ──TCP/TLS──> noether-server ──> noether-storage ──> noether-wal
                    protocol,          B+ tree, cache,     log, CRC32,
                    authentication,    checkpoint,         batched fsync
                    authorization      recovery
noether-bench ────> (generates load)
```

This is the goal. Today there is no TLS, and `noether-bench` uses the storage directly, without the server.

Dependencies point in one direction only. The storage knows nothing about the network or users, and the WAL knows nothing about the tree. `deny.toml` lists which crates may depend directly on the log, the storage, the server, the client, the protocol, and `tokio`, and `cargo deny` refuses any other. So the storage cannot depend directly on `tokio`, the server, the client, or the protocol. This does not close every way to the network: `std::net` and other crates remain possible.

## Decisions

### D1. B+ tree on 4 KiB pages

- **Decision:** a file-backed B+ tree with 4 KiB slotted pages. Large values go to overflow pages. The page size is fixed: it is part of the format of the files and the unit of the quotas, so it is not an option.
- **Reason:** reads have a predictable cost and scans are ordered. An LSM tree would write faster, but background compaction competes for the disk and tends to show up in tail latency.
- **Cost:** more random writes and higher write amplification than an LSM tree.

Each page carries its type, its identifier, the LSN of its last change, and a CRC32. The identifier detects a page written to the wrong place.

An overflow value is never changed in place: a new value uses new pages. Each overflow page stores the identity of the write that created it, and the first one lists the others. So that identities do not repeat after a restart, each one combines a 64-bit random number, drawn when the database opens, with a counter. If a read finds an identity other than the expected one, it starts over, so it never mixes parts of two values.

Bitmap pages record which pages are in use. Only operations that add or free pages touch them, one at a time, in a short section without I/O.

### D2. One tree per namespace

- **Decision:** each namespace has its own tree. The root page of each tree never moves: when the root splits, its contents move down to new pages.
- **Reason:** a scan cannot cross into another namespace, not even through a prefix calculation error. A fixed root removes the need for an extra latch on the root pointer.

The catalog, which is one more tree, maps each name to its root.

**Creating a namespace** is a single WAL record, with the root page, the bitmap and the name. So a crash leaves it whole or leaves nothing. The same holds for every operation that takes or frees pages, such as splits, new roots and large values: the pages and what refers to them change in the same record.

- **Limit:** versions before this rule used two records, and a crash between them left one page marked as in use for good. `verify` counts such pages as `leaked`. They only waste space, 4 KiB each. The database does not recover them, because knowing that nothing refers to a page requires reading every tree, and doing so at each opening would make it slow.

**Removing a namespace** has two parts:

1. The catalog gets an entry for the removed tree, under a key longer than any name, and then loses the name. The removal is confirmed when both are durable. After a crash between the two, the database finds both when it opens, drops the entry, and the namespace stays whole.
2. A thread frees the pages, one leaf at a time. After each step, what is left is a valid tree, so a crash loses no page. The last step frees the root and removes the entry, in a single WAL record. After reopening, it goes on from where it stopped. If the catalog is damaged, the database opens but frees nothing.

- **Who was using it:** the removal waits for the operations in progress on the namespace. Later ones, through an old reference, get `NamespaceRemoved`, but only when the removal is durable (D5). A write from before the removal still gets its own result.
- **Unknown entries:** only the exact key of a removed tree is freed. Any other key longer than a name comes from a newer version, so it is kept, and `verify` reports it as an error.
- **List of namespaces:** in byte order, with a limit and a way to continue, like `range_scan`, and with the same consistency (D5). It leaves out the removed ones. The storage gives all the names, so hiding the internal ones is up to the server.
- **Same name:** it can be created again at once, with another tree, and starts empty. Old references do not reach it.
- **Reason:** the removal does not depend on the size of the namespace, and no operation ever sees a page that already belongs to another one. The formats of the pages, the WAL and the control file did not change.
- **Cost:** the space comes back gradually, and only inside the data file, which does not shrink.

**Quota of a namespace:** a limit on its pages of 4 KiB, with the root, the internal pages, and the pages of large values. This is the space it takes from the disk, and `verify` compares the count with the real pages.

- **Where it is:** in an entry of the catalog with the limit and the pages in use, tied to the root of the tree. So a namespace created again with the same name does not inherit it. A version without quotas can free a root and leave its quota behind, so creating a namespace also removes any quota of its root, in the same WAL record. The formats of the pages, the WAL and the control file did not change.
- **Always right:** the count changes in the same WAL record as the pages, so a crash keeps both or neither. The page with the count stays latched until the record is in the log, so writes at the same time cannot go over the limit together.
- **At the limit:** a `put` that needs more pages than it frees fails with `QuotaExceeded`, and changes nothing. One that fits in the pages in use works, and so does `delete`. The refusal is told only when what used up the quota is durable (D5).
- **Lowering the limit** below what is in use removes nothing: the namespace just cannot grow.
- **Cost:** without a quota, a write only checks that there is none. With one, the operations that take or free pages also change one page of the catalog. They already go one at a time through the allocator, but now stay there a little longer.
- **Commands:** `set-quota` sets or takes away the limit of a namespace, with the server stopped, and `list-namespaces` shows the limit and the pages in use. Without a limit, nobody counts the pages, so none are shown. The internal namespaces cannot have one, because it could prevent taking an access away. A change of quota is not in `list-changes`.
- **Limits:**
  - `delete` may not lower the use at once, because a leaf is freed only when it is empty. Until then, the space only serves keys that go to the same leaf.
  - Giving a quota to a namespace that already has data reads most of its tree, and can take long. **Its writes wait meanwhile**, each one with a thread, so in the server the others could wait too. Its reads go on. Changing the limit later counts nothing. In the program this only happens with the server stopped: the first `set-quota` of a large namespace takes long, and the server cannot start until it ends.
  - Versions from before quotas ignore them and do not count, and their `verify` reports the entry as damage. Back in this version, `verify` tells that the count is wrong. Taking the quota away and setting it again counts from the start.
  - What this version cannot fix on its own: a namespace that the older version created on a root with an old quota keeps that quota, until it is taken away. An orphan quota, whose root is not of a namespace, limits nobody. `verify` counts it apart and goes on, and it goes away when a namespace takes that root. Its content does not matter, so a damaged one does not stop that either. If the damage gave it pages of its own, they are not freed, and `verify` counts them as leaked. If those pages are broken or belong to other data, `verify` stops with an error until a namespace takes that root. A namespace whose name was lost by damage leaves the same signs as an old version does, so `Ok` from `verify` is not enough: leaked pages together with orphan quotas can mean a lost namespace.
  - A quota entry with the wrong size is damage, and it is not ignored: the writes that take or free pages fail, **`delete` included**, and so does changing the limit. Taking the quota away and setting it again fixes it.

### D3. Per-page latches, always top-down

- **Decision:** latch coupling. Reads use shared latches. Writes descend with shared latches and take an exclusive latch only on the leaf. If the leaf must be split or removed, the descent restarts with exclusive latches, releasing ancestors as soon as they are safe.
- **Reason:** almost every write affects only the leaf, so the root does not become a bottleneck. A single acquisition order prevents deadlock.
- **Rule:** no page latch is held during a disk read, an `fsync`, or an `.await`. If a page is not in the cache, the operation releases its latches, loads the page, and restarts the descent.

There is no global tree lock. Three shared points remain: the cache table, which is split into partitions; the reservation of a WAL position, which is a short critical section; and two locks per namespace, which operations share: one is taken exclusively only by its removal, and the other, only for writes, by a change of its quota. They will be measured.

### D4. Scans without pointers between leaves

- **Decision:** after finishing a leaf, the scan descends again from that leaf's upper bound.
- **Reason:** sibling pointers would require lateral latches, which breaks the order in D3 and complicates page removal.
- **Cost:** one extra descent per leaf, normally entirely in cache.

### D5. Consistency

- `get`, `put`, and `delete` are atomic and linearizable per key.
- **Reads return only durable data.** If the leaf being read has a change still waiting for `fsync`, the response waits with it. The pages above the leaf count too, because removing a leaf changes only them. This also applies to "not found" and to each leaf of a scan.
  - **Reason:** nobody acts on data that would vanish in a crash.
  - **Cost:** read p99 may rise on heavily written pages. This will be measured.
- `range_scan` is **not a snapshot**. Each leaf is read consistently, but concurrent writes may appear in one part of the result and not in another. A key that exists for the whole scan, within the range and the `limit`, appears exactly once.
  - **Reason:** a snapshot requires MVCC, with old versions and garbage collection. That is left for a future phase.

### D6. Redo-only WAL

- **Decision:** every change enters the WAL before it reaches the data file. Each operation produces a single record, even when it splits several pages. The record is valid as a whole or not at all.
- **Reason:** without multi-operation transactions, there is nothing to undo. The record has the bytes that changed in each page and the page's previous LSN, so recovery knows nothing about the tree and refuses a record that does not match the page.
- **Torn pages:** a crash can leave a 4 KiB page half written. For this reason, the first change to each page after the **start** of a checkpoint (D9) writes the whole page to the WAL. This check is repeated when the log position is reserved, so that a checkpoint starting at the same moment is not missed.

### D7. Acknowledge only after fsync, in batches

- **Decision:** the client receives "ok" only after the record is durable. Writes that arrive during an `fsync` join the next batch together. Only one batch is written at a time, with no artificial wait to fill it.
- **Reason:** it shares the cost of `fsync` between clients without adding delay under low load.
- **WAL write or `fsync` failure:** the database stops accepting operations, reads included, and requires a restart. It stops at once, even if nobody was waiting for that write. A read already in progress can still answer. Retrying `fsync` is not safe, because the operating system may have already discarded the data.
- **Unanswered write:** if the connection drops or the database stops before the "ok", the outcome is **unknown**. The write may or may not appear after a restart. The same goes for a client that gives up waiting.
  - **It can still be made later,** unless the database stopped, and undo a newer change of the same key, even a confirmed one, without any warning. A busy server is enough for that, with nothing wrong in the network. There is no known limit for how long it takes.
  - **There is no order between connections.** Closing one does not cancel what the server already accepted from it, and a write made on another can come before. Reading the key first does not help, because the late write can still be made after the read.
  - Repeating an identical `put` or `delete` is safe only if the key does not change again, not even by the same client.

### D8. Recovery that does not hide corruption

Log format:

- The WAL is split into numbered segments, which are never reused.
- Each batch starts at a multiple of 4 KiB. Its header carries a fixed marker, the database's random identifier, the segment, a sequence number, the length, and the CRC32 of the header and records. The exact layout is in `crates/noether-wal/src/format.rs`.
- **Fixed in every version:** the marker, the format version and the database identifier, which are bytes 0 to 23 of a batch, never change place. The rest can. The first byte of each record of the storage is always its version.
- A record holds up to 1 MiB and a batch up to 4 MiB. When the next batch is full, new writes wait.

Recovery:

- **Decision:** reading stops at the first invalid batch. The database refuses to start if anything shows that it is not a single interrupted write: another segment after it, more bytes than the batch would take, or the header of a later batch at one of the following multiples of 4 KiB.
- **Reason:** a batch is written, and a segment created, only after everything before it is durable (D7). Anything after the invalid section therefore proves that it had already been acknowledged. Silent truncation would lose data.
- **Unexpected name:** a segment is named after its number, always in the same way. If any other name in the directory of the log ends with `.wal`, the database refuses to start and tells the name, because it can be a segment that was renamed. This comes before any change to `data`, `control` or the segments. The `wal` directory and the `lock` files can be created, if they are missing. Before, it ignored that file, and could open without confirmed data. The file goes back to its place by getting its old name again.
  - **Exception:** the exact name of a segment after `._`, such as `._0000000000000001.wal`, is ignored. On disks such as exFAT, macOS can keep in a file with that name what the disk has no place for, and a healthy database would be refused. We deduced this, and did not test it on a Mac. The cost is that a real segment with that name is not noticed.
  - **Limit:** this only sees names that end with `.wal`. A segment that was deleted, or that got any other name, is not there for the database, and the loss of the last one can go unnoticed, as in the limit below.
- **Incomplete tail:** otherwise, the section is treated as a normal interruption. It is durably discarded before writes are accepted. The storage tells whoever opened the database (`Db::discarded`), and the server program and its commands print a warning.
- **Limit:** corruption in the last acknowledged batch cannot be told apart from an incomplete tail, and that batch is lost with a warning. The same happens to the last batches, up to 4 MiB in total, if all their headers are damaged. If the end of the log disappears, such as a deleted last segment, the loss is noticed only when it reaches the redo point. An acknowledged batch with a damaged header is also lost with a warning if only the very start of the next batch reached the disk: up to the sequence number, which ends at byte 40, that start may not be enough to prove that there was another batch. The same goes if the first sector of the next batch is the one that did not reach the disk, even if all the others did: its header was there, and nothing in the rest shows that it is a batch.
- **Later versions:** a batch with the identifier of this database and another format version is never treated as an interrupted write, even if it is incomplete or comes after a damaged one. The database refuses to start with its own error (`UnsupportedVersion`), and no file changes. After a crash, the storage also checks the version of every record it is going to apply, before it changes its files. This reads that part of the log once more.
  - **Limit:** if less than the first 24 bytes of the batch reached the disk, nothing tells what it was, and it is discarded as an incomplete tail.
  - **Limit:** the same error can also be damage. A changed bit in the version of a batch looks like another version, and refusing is the safe side.
  - **Limit:** the log is opened before the storage sees its records. If it ends in an incomplete batch of this version, that end is discarded even when a record before it is then refused. It was never acknowledged, and every acknowledged record stays as it was.
  - **Rule for new formats:** a change that older versions cannot ignore also increases the version of the `control` file, which is refused before the log is touched (D17).
- **Check in the storage:** after a cut, positions (LSNs) are reused. Before accepting writes, the storage checks that no page has an LSN beyond the end of the log. If one does, the cut batch had been acknowledged, and the database refuses to start. This reads the whole data file, so it only happens after a crash: a clean shutdown records where the log ends. While the database is open, each page read from the disk is checked in the same way, and one with a position that the log does not have is reported as damage. A page that is already in memory is not checked again.

- **Secret identifier:** the database identifier never leaves the server. Without it, a user cannot store bytes that recovery would mistake for a batch.
- **After a failed `fsync`:** the last batch may exist only in the system's cache. Recovery writes it again before accepting new writes.

The alignment makes it possible to find the next batch even when the length is corrupted. The cost is padding in small batches.

### D9. Continuous checkpoint and disk space

- **Start:** the checkpoint records the current WAL position, called the redo point.
- **During:** pages that were already modified at that point are written gradually, at a limited rate. A page goes to disk only after the WAL is durable up to its LSN.
- **End:** after the data file's `fsync`, the redo point is written durably, in one of two alternating slots of the control file. Only then can the segments before it be deleted. Recovery always starts at the last **completed** checkpoint. This `fsync` uses its own handle to the data file: Windows runs one operation at a time on each handle, so on a shared one the `fsync` would hold back page reads.
- **Reason:** writing everything at once creates latency spikes.

Space limits:

- The WAL has a maximum size. A checkpoint starts at half of it, or earlier if the free space, without what the writes in progress will use, falls below the reserve described below, and the WAL has old segments to remove and takes at least 1/8 of that reserve. From three quarters on, the checkpoint speeds up and writes are slowed down. At the limit, new writes stop until the checkpoint finishes.
  - **Exception:** the segment in use cannot be removed. It alone can reach the limit, after a large batch, since a batch goes up to 4 MiB, or when the database opens with a smaller limit than before. Then writes go on, so that the WAL moves to a new segment and the next checkpoint removes the large one.
  - **The limit is not exact:** each write checks it once, before entering the WAL, so the ones that already did still enter. The excess grows with how many writes happen at the same time and with their size. The largest seen in a test was about 30 MiB, with 512 threads and values of 60 KB, but that is not a proven maximum.
- **How writes are slowed down:** the write enters the WAL as usual, but its confirmation is held back. The delay starts at zero at three quarters and grows with the square of the distance from there, up to 100 ms at the limit.
  - **Reason:** clients that wait for confirmations write less, so the WAL grows more slowly while the checkpoint works, instead of stopping everything at once. No thread or latch is held meanwhile, and the storage does not delay reads, not even of the same key: they only wait for durability (D5).
  - **When it ends:** at the end of the delay, or earlier if a checkpoint leaves the WAL below three quarters, if the database fails, or if it closes. A write that was already durable is confirmed even if the database failed later. The server closes the database only after it answers, so stopping it can take up to the longest delay more.
  - **Limit:** it only slows down clients that wait. One that opens more connections or sends more requests at once can still take the WAL to its limit. In the server, a write held back also counts in the requests in flight of its connection and in the memory (D11). So reads sent after 32 of them on the same connection wait, and requests of others can get `BUSY` if the memory runs out.
- The database keeps a reserve of free space, on the disks of the data and of the WAL. Reads never depend on it. With less free space than:
  - **the reserve,** the data file stops growing. A `put` that needs a new page returns `DISK_FULL`, unless a `delete` freed one;
  - **half of it,** every `put` returns `DISK_FULL`;
  - **a quarter of it,** `delete` does too, because it also writes to the WAL. The last quarter is for writes already on their way.
- Removing a namespace works for as long as `delete` does. If the catalog needs one more page for it, the data file can grow, down to the same quarter. Without this, a full disk could prevent the operation that frees the most space.
- Freeing the pages of a removed namespace follows the same limits as the writes, waits for the WAL every 32 steps, and is slowed down with them. So a large namespace does not fill the WAL at once.
- Before refusing for lack of room for the WAL, a write waits for a checkpoint, if there are old segments to remove. The segment in use cannot be removed, so it is limited to 1/16 of the reserve.
  - **The answer that refuses it is never older than the wait:** the write asks for the free space again after the checkpoint. If one ends, or the database starts to close, while the system answers, it asks once more.
  - **Limit:** it waits for two checkpoints at most, because the first may have started too early to help. If a third one gives room back during the last question, the write is still refused. Waiting for it too could go on forever.
- A thread asks the system for the free space, because that can take milliseconds. A write only asks when the last answer is too old or would refuse it.
  - **Limit:** writes about to be refused ask one at a time, each for itself, in the order they came. So each one waits for the questions of those ahead of it, plus at most one more than that from the thread that asks in the background. A write that waits for a checkpoint goes to the end of the line when it asks again.
  - **Those that fit do not wait for the refused:** a write leaves the line as soon as an answer to a question that began after it came shows enough room. That is the question in progress and the next one at most, unless the next one fails or still shows too little.
  - **Cost:** with many writes out of space at the same time, a typical refusal takes longer than it would without an order, because all of them wait for their turn, and not only some.
- Writes in progress count as space already used, because the system may not know about them yet. Each one counts as 128 KiB until its record is in the log, and as its real size from there until it is durable. So with many of them at once, refusals can start a little earlier.
- **The file grows before its new pages are used**, with real zeros. So a checkpoint never needs more space, and running out while growing only refuses that write. The exception is a crash that loses the growth: the database then opens only when there is space to repeat it.
  - **Cost:** each new page is written twice, and one write in every 64 new pages waits for 256 KiB.
- **Limit:** if other programs use up the whole reserve between two checks (every 100 ms, or 500 ms at worst), a write to the WAL can fail. That stops the database, reads included, until it is reopened. Acknowledged data is not lost. File systems that copy on write, such as Btrfs and ZFS, or that compress, can also need space to overwrite a page.
- Each namespace can have a quota of pages (D2). Changing one works for as long as `delete` does, unless the catalog needs one more page.

A leaf is freed only when it becomes empty. This is simpler than merging pages, but it can waste space after many `delete` operations.

#### Storage parts still missing

None from phase 1.

#### Server parts still missing

- TLS (D12). So the server only listens on `127.0.0.1`, and has no option to change that. Passwords cross the local connection in clear text.
- Permissions do not apply with `--no-login`: any program on the computer can read and write every namespace.
- Administration over the network, and with it the administration roles of D13. The server administrator is recorded, but the program only changes users and access by local commands, with the server stopped.
- Using the changes with the server running (D13) from the program. Only the library has them.
- Namespace administrators, and more than one server administrator.
- Changing a quota of a namespace (D2) while the server runs, and a record of who changed it.
- Options in the program for the limits of D11. Today they are only in the library.
- **A connection can stop getting answers on Windows.** The server stays open and the other connections go on, but one connection gets no more answers, for many seconds or until the client gives up. No confirmed write is lost. A write without an answer is in doubt, as in D7: it may have been made. We saw it only on Windows, with the server limited to one core of a computer with many, and under many requests at once. If you limit the server like this, set the environment variable `TOKIO_WORKER_THREADS=1` before starting it: with it, the problem did not happen in our tests. This does not mean that it never happens in other cases. We did not measure Linux, a computer with only one core, or how much the variable changes the speed.

Required before accepting connections from outside:

- From the list above: TLS.
- Creating a user, and creating or removing a namespace, while the server runs. Giving and revoking access, changing a password, and removing a user already work (D13).
- Recording which person made each change. Today every change is by the local operator.
- A solution for the login block between users who share an IP (D13).

### D10. Tokio for the network, dedicated threads for storage

- **Decision:** Tokio handles connections. Storage access runs on a fixed set of threads with a bounded queue. A full queue returns `BUSY`.
- **No thread blocked on fsync:** after placing the record in the WAL, the thread is free. The response is sent when the log reports that the record is durable. The wait in D5 works the same way.
  - **Who answers:** the thread of the log only passes the news on. Another thread sends these answers, so that a slow one does not delay the next batch.
  - **Limit:** a waiting request leaves the queue, but still counts in the requests in flight of its connection and in the memory for requests (D11). So the waiting ones are always bounded.
  - **If the `fsync` fails,** all of them get an error. When the server stops, it waits for the log before it closes the database.
  - **What still holds a thread:** a write waits for room when the next batch is full (D8), when the log reaches its maximum size, or when there is little free space (D9). Reading a page from disk also does, and so does cleaning the cache when it has too many changed pages. If this takes all the threads, reads wait too.
- **Fair sharing:** each user can occupy at most part of the queue, and each connection has a cap on requests in flight.
  - **What counts:** every request of the user in progress, in all their connections: in the queue, in a thread, waiting for the disk, or with the answer still to be sent. Counting only the queue would let one user take all the threads and the memory.
  - **At the limit,** the request gets `BUSY`, as with a full queue, and the connection goes on. The others are not affected.
  - **When a place comes back:** right before its answer is sent, so a client that waits for each answer never finds its own place still taken. If the client leaves, the place comes back when the request ends, so reconnecting does not give more.
  - **Memory:** the server only keeps a count for users with a connection or a request in progress. Only a right password creates one, so invented names do not.
  - **With `--no-login`,** nobody knows whose a request is, so this limit does not apply. The other ones do, but one program can fill the queue and delay the others.
  - **Limit:** it does not give each user an equal turn. Requests are still answered in order of arrival, so the others can wait behind the part of a busy user. Several users together can still fill the queue, or the storage threads if the disk is slow.
- **Reason:** blocking disk I/O inside Tokio would delay unrelated connections. An unbounded queue would trade a visible error for growing latency.

### D11. Binary protocol with explicit limits

- **Decision:** each frame carries its length, version, operation, request identifier and, for data operations, the namespace.
- The frame length is validated before memory is reserved for it. Key and value lengths are validated inside the frame, before any copy.
- A nonexistent namespace and a namespace without permission return the same error.
- **One valid encoding per message.** Extra bytes, a wrong length, or an unknown value are errors, so two programs cannot read the same bytes differently. The exact layout is in `crates/noether-protocol/src/lib.rs`.
- The length and the version are always in the same place, so any version can refuse another one.
- **After an error:** a request over a limit gets an error, and the connection goes on. If the frame is too large, makes no sense, or is from another version, the server answers and closes, because the two sides no longer agree on what the bytes mean.
- Errors are codes without text, so they cannot leak data. A wrong user and a wrong password have the same code. New codes can be added without a new version: an older client reports an unknown error for that request.
- **Quota used up:** a `put` that needs more space than the quota of the namespace has left (D2) gets `QUOTA_EXCEEDED`, and has no effect. The connection goes on, and reads and `delete` still work. This code was added later: an older client reports it as unknown. **Limit:** when the quota is almost used up, a user who can only write can find out whether a key exists, and about how large its value is: replacing a value can fit where a new key does not. The attempt replaces the value.
- **Login:** the client sends nothing else until the answer arrives, and a connection logs in only once. After that, or with `--no-login`, any login is refused as a wrong password, without being checked. To change users, the client opens another connection. User names and passwords are UTF-8, compared byte by byte, and names have no control characters.
- **Before the login,** every request that is not a login gets `LOGIN_REQUIRED`, whatever else is wrong with it, except for the errors that close the connection. The deadline of 5 s only counts the time waiting for the client. It starts again after a wrong password, but not after other requests, so nobody stays connected without trying to log in.
- **Several requests at once:** answers may come in any order, so the client does not reuse the identifier of a request still without an answer. The server refuses a repeated one and closes the connection.
- **Memory:** each request reserves room for its largest possible answer before it goes to the queue, and gives back what it does not use. Without room, it gets `BUSY`. The frame of each connection still being received does not count: at most 128 KiB for each one.
- **Limits per connection:** with 32 requests in flight, the server stops reading until one is answered. Connections above the limits are closed without an answer. All addresses of the computer itself count as one, so a single local program can use up the 64 connections and keep the others out.
- **Stopping:** the server stops accepting and reading, answers what it already received, and closes the database.
- When a connection closes, for any reason, the writes still without an answer have an unknown outcome (D7).

The client library, `noether-client`, follows these rules:

- **One connection for many tasks.** It never has more than 32 requests without an answer. The others wait for their turn, and that counts in the deadline that every request has.
- **Writes in doubt have their own error,** `UnknownOutcome`: when the deadline ends or the connection is lost after the write started to be sent, when the server answers with an internal error, or with a code that the client does not know. Any other error means that the write had no effect. The client never repeats a request or connects again by itself, and D7 says when it is safe for the program to repeat one.
  - The server closes idle connections, so a write sent at that moment is in doubt too.
  - An error that closes the connection leaves every write without an answer in doubt.
- **Giving up:** a request whose deadline ends, or that the program drops, is not sent if it had not started to be. If it had, the frame goes whole, and it keeps its place and its identifier until the answer comes. If the server never answers, the places can run out, and the program has to connect again.
- **The server is not trusted either:** the length of an answer is checked before memory is reserved, up to 4 KiB until the login and 128 KiB after it. An answer to a request that does not exist, of another kind, or with items that the scan did not ask for closes the connection. So does a frame that takes more than 10 s to arrive after it started, or to be sent.
- **Limit:** the client only checks whether an answer makes sense. A false server can still give wrong values, or confirm a write that was not made.

| Limit | Default |
| --- | --- |
| Key | 512 bytes |
| Value | 64 KiB |
| Name of a namespace | 255 bytes |
| Name of a user / password | 64 bytes / 1,024 bytes |
| Frame before authentication | 4 KiB |
| Frame after authentication | 128 KiB |
| Scan `limit` | 1,000 items |
| Connections in total / per IP | 1,024 / 64 |
| Requests in flight per connection | 32 |
| Storage threads | 64 |
| Storage queue | 1,024 |
| Requests in progress per user, in all connections | 256 |
| Memory for requests and answers | 256 MiB |
| Deadline for TLS and login | 5 s |
| Deadline to receive a started frame | 10 s |
| Deadline for the client to receive the response | 10 s |
| Idle connection | 5 min |
| Deadline for requests in flight when stopping | 10 s (3 s in the Windows program) |
| WAL | 1 GiB |
| Longest delay of a write near the WAL limit | 100 ms |
| Free space reserve | 256 MiB |
| Page cache | 256 MiB |

The limits of keys, values, names, passwords, frames, and scans are fixed in phase 1. The others are configurable, today only from the library, and none can be turned off. They are starting points, to be revised with measurements.

A scan response also respects the frame size and may carry fewer items than requested. It says whether there may be more, and the client continues after the last key it received. The 512-byte limit guarantees several separators per internal page.

### D12. Secure by default

- The server listens on `127.0.0.1`. Any other interface will require an explicit flag **and** TLS configured. Today there is neither, so it listens nowhere else.
- **TLS on localhost** will be optional but recommended on shared machines: without it, the client cannot know whether it is talking to the real server. The client sends a password without TLS only if its user explicitly asks for it: today, by calling `connect_with_password_without_tls`. It has no TLS yet, so it only accepts addresses of the computer itself. **Limit:** if that port is forwarded, as by an SSH tunnel, passwords and data can leave the computer, and the client cannot notice.
- There is no default user or password. The `create-user` command creates the first credential and reads the password from the terminal or a file, never from a command-line argument.
- Without a credential, the server does not start and explains what is missing. The only exception is `--no-login`, which has to be asked for and prints a warning.
- **Data directory:** on Linux and macOS, it is created with owner-only access, and the server does not start if group or others have access. On Windows, phase 1 does not check permissions: the server and the commands say so when they open the database. There is no default directory: `--dir` is always needed.
- **Password file:** on Linux and macOS, `create-user` and `set-password` refuse one on which group or others have any permission. On Windows, there is no such check, so the operator has to protect the file.
- TLS will use rustls, without OpenSSL. The proposed cryptographic provider is `ring`.

### D13. Authentication and authorization

Passwords and login:

- Passwords use Argon2id with a per-user salt. Initial parameters: 19 MiB, 2 iterations, 1 lane. The comparison is the one provided by the crate, in constant time.
- At most 4 verifications run at once, with up to 2 per IP, and a queue of 64 logins. Each connection attempts one login at a time.
- After 5 failures by the same user from the same IP, each new attempt waits longer, up to 30 s. There is no permanent lockout: the wait ends by itself, and failures from one IP do not affect other IPs.
  - The waits are 1, 2, 4, 8, 16, and then always 30 s. A right password, or 15 minutes without a failure, starts the count again. Names that do not exist count too.
  - Of several attempts that waited at the same time, one is checked and the others get `BUSY`. So opening more connections does not give more guesses.
  - **Limit:** someone at the same IP who keeps failing on purpose with the name of another user can **block the logins of that user while the attack lasts**, and not only delay them. On this computer, all programs share one IP. This has to be rethought before the server accepts connections from outside, where many users can share an IP too.
  - Whoever disconnects while waiting, or closes only their sending side, gets no answer, gives back the place of the connection at once, and finds the same wait when they return. If the client had already sent something after the login, the server only notices at the end of the wait.
  - The server remembers up to 10,000 pairs of user and IP, and forgets the oldest first.
- A nonexistent user also goes through a verification, so that response time does not reveal which names exist.
- The hashes are read when the server starts, and the one of a user again after a change of that user. The server refuses to start if one is damaged or has other parameters, because those would take a different time.

Permissions:

| Role | Can |
| --- | --- |
| Read on a namespace | `get` and `range_scan` |
| Write on a namespace | `put` and `delete` |
| Namespace administration | Grant and revoke read and write on that namespace |
| Server administration | Create and remove users and namespaces, set quotas, and appoint namespace administrators |

The two administration roles do not exist yet, as [listed above](#server-parts-still-missing). Until then, the local operator manages users, namespaces, quotas, and access.

- The default is to deny. No administration role includes reading or writing data.
- An administrator can grant access to themselves. Preventing this would be an illusion, because they could use another account. For this reason, every permission change is explicit and recorded: who made it, for whom, on which namespace, and when.
- The first credential has server administration. The last server administrator cannot be removed.
- The check lives in a single place, before the request reaches the storage. A namespace that is denied, internal, or that does not exist gets the same answer there.
- Only the changes of access are stored, in an internal namespace, numbered from zero. The access of each user is the sum of them. So a change and its record are one write, and a crash cannot leave one without the other.
- Each change has its own number inside, and the count of changes is stored in another internal namespace: zero before the first change, and updated after each one.
- The changes are read when the server starts, and again at each change made while it runs. It refuses to start if one is damaged, missing, copied or moved to another place, or if the count is missing or does not match, because an access that was taken away could be back. This includes the last change. The local commands refuse the same.
- It also refuses changes that no command makes after the ones before them, such as removing the administrator, creating a user who already has changes, or changing one who was removed. Nothing is deleted before every change is accepted. **Limit:** the creation of older users was not recorded, so in their databases a change to a name that never existed is only noticed if it needs a stored user.
- One change more than the count is what a crash between the two writes leaves, also after the first change. It is accepted, and the count is corrected before any other change. Until then, the loss of that change alone would not be noticed.
- **Limits:** the server does not notice
  - someone who changes the files on purpose, who can also change the count;
  - a record with other rights, another user, or another action, if it still makes sense after the ones before it and the storage accepts its page: each page has a CRC32, but the record has no check of its own;
  - the whole database going back to an older state, because the count goes back with it. This happens with an old copy, or in the rare case of D8 in which a crash loses the last batches of the log. After restoring a copy, or after the warning that the log had an incomplete end, check the access with `list-users`. If whole files of the log disappear, there may be no warning.
- **Versions from before permissions ignore them.** They open the same database, and any user who logs in can read and write everything. Do not run one of them on a database that depends on permissions.
- **Limit:** the record is never trimmed, so it grows with each change, by less than 450 bytes, not counting unused space in the pages. Only the changes by the local operator add to it, by command or through the library, and giving or taking away what would change nothing adds nothing.
- Creating a user, replacing a password, and removing a user are recorded in the same place, without the password or its hash, and before they are done. So a crash never leaves one of them without a record. **Limit:** if a command fails or is interrupted, its record of a creation or of a new password can be there without the change having been made. Repeating the command makes it, and leaves another record. Until then, the user of an interrupted password change cannot log in with either password.
- Removing a user takes effect with its record: from then on, the user can do nothing and has no access. If a crash comes before the user is deleted, the next opening finishes it. A new user with the same name starts without access, and creating it again does not bring the old password back. The changes of the removed user stay in the record.
- Removing a namespace is recorded twice: before anything else, with the end of every access to it, and when it is over. From the first record on, nobody can use it, and the next opening finishes what a crash interrupted, also without login. After the second one, a namespace with the same name is a new one: it starts empty and without access. So a crash never leaves the name free with old accesses, and no opening removes the new one by mistake.
  - The command deletes all the data, with no way back, so the name has to be repeated in `--confirm`. The space is freed later, while the database is open (D2). The old bytes can stay in the files until something else is written over them, and copies of the database have them too.
  - **Limit:** a tampered record that becomes a removal makes the next opening of the server or the next command, even `list-users`, delete the data of the namespace, with no way back.
  - **Limit:** the command needs to write its record first, so with less than 128 MiB free it is refused, although the storage could still remove the namespace (D9). Below 256 MiB, it can also be refused if the record needs a new page. To free space then, `delete` works down to 64 MiB.
  - **Limit:** if the removal is interrupted after the first record, and a version from before permissions then writes to the namespace, the new version still finishes the removal, and deletes what was written later too.
  - If a program removes a namespace directly through the storage, there is no record. Creating it again through the server first records the end of the old accesses. **Limit:** if the program also creates it again directly, the old accesses stay, and the server has no way to notice.
- If the creation of the server administrator was interrupted, and a version from before permissions then created another user, the commands refuse every other change of users and accesses until `create-user` finishes the administrator.
- Each stored user has the hash and the number of the change that made it: the creation or the last new password. If that number is not the one of the last such change, only that user is out, and the others log in as usual. This is what remains if the page of the users goes back to an older state, or if a crash or an error comes between the record of a new password and the password itself.
  - The client gets the same error, after the same work, as for a user that does not exist. The operator sees the name in a warning when the server starts, and in `list-users`. `set-password` solves it, also for the server administrator. If no user can log in, the server does not start, and says why.
  - Users stored by older versions have no number, and keep their password until the next change of it. The server remembers, beside the count, from which change on every password has a number. This is written once, before the first new password of this version, and never again. A user without a number whose password changed from there on is out too. So a crash in the middle of the first change does not leave the old password working either.
  - The server and the commands treat it as damage, and refuse as above, if that mark has another size, is after the next change, or is missing while some user has a number.
  - **Limit:** a user without a number has no protection for changes from before the mark. If the page of the users had already gone back to an older password by then, nothing shows it.
  - **Limit:** a user without a number also does not tell whose password it is. If someone who can change the files swaps two of them, each user logs in with the password of the other, and nothing shows it. This lasts, for each of the two, until that user gets a new password.
  - **Limit:** with less than 128 MiB free (D9), `set-password` is refused before it changes anything. But if the space runs out between the record of the change and the password, the user is out, even the server administrator. Free some space on the disk, and then repeat `set-password`.
  - **Limit:** if the users and the changes go back to an older state together, nothing shows it, as said above.
  - **Older versions refuse to start with login** once one user has a number. Their local commands do not read the passwords, so they still open the database, and so does `--no-login`. A password stored by one of those commands has no number, so its user is out until `set-password` is repeated in this version.
- A server that has permissions, but is from before these records, refuses to start with a database that has them. The ones from before permissions open it and ignore everything, as said above.
- **Changes while the server runs:** the library can give and revoke access, replace a password, and remove a user, with effect on the connections already open. Each change is first stored, with the same rules and the same record as the local commands, and then the server reads that user again. They are made one at a time.
  - **When it counts:** once the change returns, no request is accepted with the access from before. A request is accepted when its permission is checked, right after the whole request arrives. The check and the change use the same lock, so there is no moment between them.
  - **Requests in progress when an access is revoked:** the ones already accepted go on and are answered, even if they are still in the queue. So a write accepted before can reach the disk after the change returned. Refusing them would not undo the ones already in the storage, and the client could not tell one case from the other. The limits of D11 bound how many there are.
    - **Limit:** a `get` or `range_scan` accepted before can also end after the change returned, and give a value written after it. There is no deadline for this if the disk is slow. To cut the answers too, replace the password or remove the user.
  - **A new password, or a removed user:** every connection of that user is closed, without waiting for the answers. The same password again also closes them. A request still in the queue is dropped when its turn comes, and one that a thread already took ends without an answer. Until then, it still counts in the part of the queue of that user (D10), also for new connections. So a write can have been made or not, as in any connection that breaks. A login that was being checked with the old password is refused, or its connection is closed.
  - **If a change fails,** it can have been stored or not. The server reads the user again anyway, and applies what is stored. If it cannot read that, it closes the connections of the user, who stays out until a change of that user works or the server starts again.
  - **Cost:** each change reads the whole record again, so it takes longer as the record grows. It does not hold back requests while it reads.
- A change made by a local command, or by the library while the server runs, has "local operator" as its author, because the server does not know who is using the computer.
- Users from before permissions keep their password, and start without access. If there is only one, it is the server administrator.
- Credentials are kept in an internal area that the data API cannot reach: a namespace of the same database whose name starts with a zero byte. The server answers requests for any such name as if it did not exist, with or without login.

### D14. Sensitive data in memory and logs

- Passwords use types with `zeroize`, and so will the keys of TLS. This reduces exposure but does not reach copies made by the operating system, such as swap. The server wipes its own copies: the frames and buffers that a login goes through, and the password that `create-user` and `set-password` read.
  - **Not wiped:** the working memory of the `argon2` crate, 19 MiB derived from the password, and the memory that `rpassword` uses while the password is typed. Both go back to the system or to other uses of the program as they are.
- Sensitive types do not implement a `Debug` that shows their contents. There is no log of requests yet: the server only prints warnings and errors. When there is one, it will record operation, size, duration, and result, never keys, values, or credentials.

### D15. Restricted `unsafe`

- The workspace forbids `unsafe` in `Cargo.toml`, which covers libraries, executables, and tests. Every crate in `crates/` inherits this. A test fails if one of them does not, or if the workspace stops forbidding it. If a measurement ever justifies it, only `noether-storage` may use it, and each block needs a `SAFETY` comment with the justification and the invariant. Clippy enforces the comment.

### D16. Replaceable parts for testing

- **Decision:** disk access in the WAL and the storage goes through a dedicated interface. The protocol parser and configuration validation are functions without I/O.
- **Reason:** this is the only way to simulate a cut in the middle of a write, an `fsync` failure, a full disk, and the loss of data that was not yet durable. Adding it later would be expensive.
- **Clock:** with the `simulation` feature, which is only for tests, the storage takes the time and the random bytes from a seed, so the same calls always do the same.
- **Limit:** the clock of the server is not replaceable. Its tests of deadlines use the real one, or give the time to the function that calculates them.
- **Not for applications:** the disk interface (`Dir`, `LogFile`, `StdDir` and `Db::open_in`) is only visible because the tests of several packages need it. It is left out of the documentation and can change in any version. The errors of the WAL are not visible either: they become the errors of the storage.

### D17. Frozen disk format

- **Decision:** the disk format is frozen: the names and contents of the data file, the `control` file and the log, and the records that the server stores for users, accesses and changes. It also covers the `lock` files. The network protocol and the interfaces of the libraries are not part of this, nor are choices that every version reads the same way: the size of the log segments, how much the data file grows at a time, which free page is used first, and when a checkpoint runs.
- **Reason:** whoever stores data has to be able to use it with a later version.

Rules for changing it:

1. **A new version opens the databases of this format, or includes a tool that converts them.** Either way, the contents stay the same, whether the databases were closed or have to be recovered from the log, and an interrupted conversion loses no data. A version that needs the conversion refuses to open the database, changes no file, and says how to convert it. Today no version needs one, so there is no such tool yet.
2. **What an older version cannot ignore gets a new version number.** It can ignore something only if it still reads and writes everything else correctly, and the new version can handle what it leaves behind.
   - **In the storage,** the version of the `control` file goes up. The older version then refuses to open the database, with `UnsupportedVersion`, and changes no file. Pages and entries of the catalog have no version of their own, so this is the only way to protect them. If the log changes, the version of the batch or of the record, whichever changed, goes up too (D8).
   - **In a database that already exists,** both copies in the `control` file get the new version before anything else is written in the new format. The order is: write the current copy again with the same bytes, write the new version to the other copy, and then over the current one, with an `fsync` after each write. The current copy can be the only good one, so a crash must never find both damaged. This is a rule for the future: no code does it today, and no test has covered a crash in the middle. In a new database, the `control` file is still the last one written.
   - **In the server,** the version of the record goes up.
   - **Raising a limit is also a change of format,** even if no byte changes place: the sizes of a batch (4 MiB), a record of the log (1 MiB), a namespace name (255 bytes), a key (512 bytes), a value (64 KiB) or a user name (64 bytes). An older version can take what is larger for damage.
3. **What makes the refusal possible never changes place:** the name `control`, directly in the directory of the database, and its two copies, at bytes 0 and 4096; in each copy, the marker and the version (bytes 0 to 7) and the CRC32 of bytes 0 to 43 (bytes 44 to 47); the name `wal`, of the directory of the log; in the log, what D8 lists; in each record of a user or of a change, the version in the first byte.
4. **The locks stay the same:** the files named `lock`, in the directory of the database and in `wal`, and the kind of lock taken on them. Only they keep an older and a newer version from using the database at the same time, because the `control` file is read only when it opens.
5. **Every new format gets example databases,** in `crates/noether-server/tests/format/`. The ones already there are never written again.

The tests open a copy of each example and compare its contents. A separate reader, which shares no code with the database, also checks that new databases are still written in this format. Other tests raise each version and check the refusal. That nobody replaces an old example, or forgets to raise a version, depends on the review of each change.

Limits:

- **No way back:** once a version with a newer format changes the `control` file, or a conversion does, the older one does not open the database any more. Going back needs a copy from before.
- **Records of the server:** the storage opens before the server reads them, so its files can change, as in any opening, before the refusal. The users, accesses and changes stay the same. Only who reads a record refuses it: `--no-login` ignores users and accesses, the local commands do not refuse a user because of the version of the stored password, and a program that uses the storage directly reads neither. If only that version is newer, `set-password` replaces the password with one in its own format.
- **Older development versions:** the ones from before the check of later versions refuse a newer `control` file, but can take a newer batch in the middle of the log for an interrupted write, and cut it. This is why rule 2 does not depend on the version of the log alone. Versions from before permissions or quotas ignore them (D2, D13).
- **Older databases:** the ones from before the current markers of the files, `NTRCTL` and `NTRWAL`, do not open. The ones with these markers but from before the examples use the same version numbers, but no example covers them.
- **Examples:** they are small and do not have every case. For instance, none has a data file large enough for a second bitmap page.
- **Damage:** a frozen format does not protect the data from a bug or from a failing disk. Keep copies.

## Testing and measurement

- `proptest` compares sequences of operations with a `BTreeMap`.
- Crash tests interrupt writes at varied points and check recovery.
- Authorization tests confirm denial for every operation.
- Malicious input tests and `cargo-fuzz` cover the protocol parser.
- `noether-bench` generates load at a constant rate and counts latency from the **scheduled** send time. A server pause therefore shows up in the result instead of reducing the load. It reports p50, p99, and p99.9. Today it measures the storage directly, in the same process. Measuring over the network is planned.

No performance number will be published without a reproducible measurement.

## Open questions

1. **p99 target.** The operation, rate, dataset, and reference hardware are still to be defined. The first measurement will serve as a baseline.
2. **Directory permissions on Windows.** How to check ACLs without `unsafe` in the server.
