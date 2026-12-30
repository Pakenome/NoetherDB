use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

/// Directory that holds the log segments, or the other files of the storage. Tests replace it to simulate failures.
pub trait Dir: Send + Sync + 'static {
    /// File type returned by this directory.
    type File: LogFile;

    /// Names of the files in the directory.
    fn list(&self) -> io::Result<Vec<String>>;
    /// Creates a file, failing if it already exists.
    fn create(&self, name: &str) -> io::Result<Self::File>;
    /// Opens an existing file for reading and writing.
    fn open(&self, name: &str) -> io::Result<Self::File>;
    /// Removes a file.
    fn remove(&self, name: &str) -> io::Result<()>;
    /// Makes file creations and removals durable.
    fn sync(&self) -> io::Result<()>;
    /// Bytes this process can still write on the disk of the directory.
    fn free_space(&self) -> io::Result<u64>;
}

/// File with positioned reads and writes.
pub trait LogFile: Send + Sync + 'static {
    /// Fills the buffer from `offset`, failing if the file ends first.
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()>;
    /// Writes the whole buffer at `offset`.
    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()>;
    /// Current length in bytes.
    fn size(&self) -> io::Result<u64>;
    /// Cuts or extends the file.
    fn set_size(&self, size: u64) -> io::Result<()>;
    /// Makes contents and length durable.
    fn sync(&self) -> io::Result<()>;
}

const LOCK_FILE: &str = "lock";

/// Directory in the file system, locked against use by another process.
#[derive(Debug)]
pub struct StdDir {
    path: PathBuf,
    lock: File,
}

impl StdDir {
    /// Opens the directory, creating it with owner-only access where supported.
    ///
    /// Fails with [`io::ErrorKind::WouldBlock`] if it is already in use and, on
    /// Unix, with [`io::ErrorKind::PermissionDenied`] if other users have access.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        match create_private_dir(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => check_private(&path)?,
            Err(e) => return Err(e),
        }
        // Also when it already exists: a crash may have come between its creation
        // and this sync.
        match path.parent() {
            Some(parent) if parent.as_os_str().is_empty() => sync_dir(Path::new("."))?,
            Some(parent) => sync_dir(parent)?,
            None => {}
        }
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        private(&mut options);
        let lock = options.open(path.join(LOCK_FILE))?;
        lock.try_lock().map_err(io::Error::from)?;
        Ok(StdDir { path, lock })
    }
}

/// Closing the file is not enough on Unix: a program started by another thread holds a
/// copy of it for a moment, and the lock would last as long as the copy.
impl Drop for StdDir {
    fn drop(&mut self) {
        // If this fails, closing the file still releases the lock.
        let _ = self.lock.unlock();
    }
}

impl Dir for StdDir {
    type File = StdFile;

    fn list(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(&self.path)? {
            // Segment names are ASCII, so any other name is not ours.
            if let Ok(name) = entry?.file_name().into_string() {
                names.push(name);
            }
        }
        Ok(names)
    }

    fn create(&self, name: &str) -> io::Result<StdFile> {
        let mut options = OpenOptions::new();
        options.read(true).write(true).create_new(true);
        private(&mut options);
        options.open(self.path.join(name)).map(StdFile)
    }

    fn open(&self, name: &str) -> io::Result<StdFile> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.path.join(name))
            .map(StdFile)
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        fs::remove_file(self.path.join(name))
    }

    fn sync(&self) -> io::Result<()> {
        sync_dir(&self.path)
    }

    fn free_space(&self) -> io::Result<u64> {
        fs4::available_space(&self.path)
    }
}

/// File in the file system.
#[derive(Debug)]
pub struct StdFile(File);

impl LogFile for StdFile {
    fn read_exact_at(&self, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
        while !buf.is_empty() {
            match read_at(&self.0, buf, offset) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => {
                    buf = &mut buf[n..];
                    offset += n as u64;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn write_all_at(&self, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
        while !buf.is_empty() {
            match write_at(&self.0, buf, offset) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => {
                    buf = &buf[n..];
                    offset += n as u64;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn size(&self) -> io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }

    fn set_size(&self, size: u64) -> io::Result<()> {
        self.0.set_len(size)
    }

    fn sync(&self) -> io::Result<()> {
        // Also flushes the length, which is the only metadata recovery needs.
        self.0.sync_data()
    }
}

#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;

#[cfg(unix)]
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    file.read_at(buf, offset)
}

#[cfg(windows)]
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    file.seek_read(buf, offset)
}

#[cfg(unix)]
fn write_at(file: &File, buf: &[u8], offset: u64) -> io::Result<usize> {
    file.write_at(buf, offset)
}

#[cfg(windows)]
fn write_at(file: &File, buf: &[u8], offset: u64) -> io::Result<usize> {
    file.seek_write(buf, offset)
}

#[cfg(unix)]
fn create_private_dir(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    fs::DirBuilder::new().mode(0o700).create(path)
}

#[cfg(not(unix))]
fn create_private_dir(path: &Path) -> io::Result<()> {
    fs::create_dir(path)
}

#[cfg(unix)]
fn check_private(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    if fs::metadata(path)?.permissions().mode() & 0o077 == 0 {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::PermissionDenied,
        "a directory of the database is accessible to other users",
    ))
}

#[cfg(not(unix))]
fn check_private(_: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn private(options: &mut OpenOptions) {
    use std::os::unix::fs::OpenOptionsExt;
    options.mode(0o600);
}

#[cfg(not(unix))]
fn private(_: &mut OpenOptions) {}

#[cfg(unix)]
fn sync_dir(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

/// Windows has no directory sync. NTFS journals creations and removals.
#[cfg(not(unix))]
fn sync_dir(_: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_copy_of_the_lock_does_not_outlive_the_directory() {
        let name = format!("noether-wal-lock-{}", std::process::id());
        let path = std::env::temp_dir().join(name);
        let _ = fs::remove_dir_all(&path);
        let dir = StdDir::open(&path).unwrap();
        // What a program started at this moment holds.
        let copy = dir.lock.try_clone().unwrap();
        let in_use = StdDir::open(&path).unwrap_err();
        assert_eq!(in_use.kind(), io::ErrorKind::WouldBlock);
        drop(dir);
        let again = StdDir::open(&path);
        drop(copy);
        let kept = StdDir::open(&path).unwrap_err();
        drop(again.expect("the copy kept the lock"));
        fs::remove_dir_all(&path).unwrap();
        assert_eq!(kept.kind(), io::ErrorKind::WouldBlock);
    }
}
