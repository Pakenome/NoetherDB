# Copying and restoring a database

**English** · [Português](backup.pt-BR.md)

There is no backup command yet. A copy is made with the tools of the system, **with the server stopped**, and checked with the `verify` command. NoetherDB is under development, so do not use it in production.

## Making a copy

1. **Stop the server** with Ctrl+C, and wait until the program ends. Do not start it again before the copy is done: nothing prevents that.
2. **Copy the whole directory** to one that does not exist yet, on another disk if possible. The database is the `control` and `data` files and everything in `wal`. One without the others is of no use. The files named `lock` are not needed, but do no harm.

   On Linux and macOS, `-p` keeps the permissions, and `-L` copies the contents of a link, not the link. Without the permissions, the copy is not opened, because the directory and `wal` have to be only yours (`chmod 700`):

   ```sh
   cp -RpL my-data my-copy
   ```

   On Windows, in PowerShell. It also copies the contents if `wal` is a junction. Nobody checks there who can read the directory, so choose a place that only you can read:

   ```powershell
   Copy-Item -Recurse my-data my-copy
   ```

3. **Check the copy**, as below.

**A copy cannot have links.** If `wal` is a link, for instance to another disk, copy what is in it, as the commands above do. Do not use hard links either, as `cp -al` and `rsync --link-dest` do: the copy would be the same files as the original.

**After a crash,** a copy works too, if it has everything and was made before anything opened the database again. That includes the commands, such as `list-users`. The copy recovers itself when it is opened.

**Never copy with the server running.** The system may allow it without a warning, but the files are from different moments. In a test, 12 copies were made during writes: 10 did not open, and 2 did. Those two are the worst case, because they seem to work.

## Checking a copy

```sh
cargo run --release -p noether-server -- verify --dir my-copy
```

It reads every page in use, and shows the namespaces, how many keys each one has, and how many users and changes there are. It never shows keys or values, and never creates a database.

- **It changes the files, so always check a copy,** never the only one that you have. Opening a database recovers its log, if needed, and closing it writes the result. `control` can change, and `data` too after a crash, **even when the database is refused**. The contents stay the same, except for an incomplete end of the log, which is cut.
- **It refuses links,** symbolic or hard, and junctions, because it would change the original through them. The directory given can be a link. **On Windows it does not see hard links,** so never check a copy that has them.
- **It refuses other names in the log,** such as `… - Copy.wal`, that some programs give to copies, because they can be files of the log that lost their names. The database refuses to open with them too. Copy again, without changing the names.
- **Only check directories from a source that you trust.** Someone who can write in one can still replace a file between this check and the opening.
- **Exit code:** 0 if no damage was found, 2 if the end of the log was incomplete and was cut, and 1 for anything else, such as damage, a directory without a database, one in use, or one of a newer version.
- **An incomplete end** is normal after a crash: it is a write that was never confirmed. It can also be damage to the last confirmed one. In a copy of a database that was closed, it is never normal: make another copy. It is cut the first time, so the next `verify` does not show it.

**No damage found does not mean that the copy is right.** It does not check:

- whether all the files are there, whole and from the same copy. These can be accepted, with writes missing, even confirmed ones:
  - an older `data` with the other files from a newer copy;
  - an old page, right by itself, in a newer `data`;
  - after a crash, a `wal` without its last file;
  - after a crash, a log cut exactly between two batches of writes.

  So always copy the whole directory at once, with the server stopped, and make sure that the copy ended without errors;
- whether the copy is recent, or of the right database: look at the namespaces and at how many keys they have.

## Restoring

1. **Stop the server.** Give the current directory another name, and keep it until everything works.
2. **Copy the backup to a new directory.** Never copy over an old one: files that stay there can mix with the ones from the copy. Keep the backup itself as it is.
3. **Check it** with `verify`, and see the users with `list-users`.
4. **Start the server** in the new directory.

**Old passwords and access come back too.** A password that was replaced works again, and so do the users that were removed and the access that was revoked after the copy. Change them again before starting the server.

## Precautions

- **A copy is as secret as the original.** It has all the data, without encryption, the hashes of the passwords, and an identifier of the database that must not leak ([D8](design.md#d8-recovery-that-does-not-hide-corruption)).
- **Never use the copy and the original at the same time.** Nothing prevents two servers on different ports. Each one gets different writes, and there is no way to join them later.
- **Never mix files of two copies,** or of a copy and the original. All have the same identifier, so this may not be noticed, and data is lost.
- **Restore a copy from time to time,** in another directory, to know that you can.
