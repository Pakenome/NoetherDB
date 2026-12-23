//! Failures at every disk operation, concurrency, full batches and rotation.

mod common;

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use common::{Disk, Rng, SimFile};
use shannon_wal::{ALIGNMENT, Dir, Error, LogFile, Lsn, MAX_RECORD, Options, Wal};

const DB: [u8; 16] = *b"0123456789abcdef";
const BLOCK: usize = ALIGNMENT as usize;
const SEEDS: u64 = 32;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    /// One operation fails and the disk recovers.
    Once,
    /// Nothing works from that operation on, as when the power goes out.
    Forever,
}

#[derive(Default)]
struct Plan {
    fault: Option<(usize, Fault)>,
    operations: usize,
}

/// Disk that fails at the chosen operation, whatever its kind.
#[derive(Clone, Default)]
struct Faulty {
    disk: Disk,
    plan: Arc<Mutex<Plan>>,
}

struct FaultyFile {
    owner: Faulty,
    file: SimFile,
}

impl Faulty {
    fn new(disk: Disk) -> Self {
        Faulty {
            disk,
            plan: Arc::default(),
        }
    }

    /// Restarts the count and sets which operation fails.
    fn arm(&self, fault: Option<(usize, Fault)>) {
        *self.plan.lock().unwrap() = Plan {
            fault,
            operations: 0,
        };
    }

    /// Whether the armed operation was reached.
    fn fired(&self) -> bool {
        let plan = self.plan.lock().unwrap();
        plan.fault.is_some_and(|(at, _)| plan.operations > at)
    }

    fn fails(&self) -> bool {
        let mut plan = self.plan.lock().unwrap();
        let now = plan.operations;
        plan.operations += 1;
        match plan.fault {
            Some((at, Fault::Once)) => now == at,
            Some((at, Fault::Forever)) => now >= at,
            None => false,
        }
    }

    fn check(&self) -> io::Result<()> {
        if self.fails() {
            return Err(io::Error::other("injected failure"));
        }
        Ok(())
    }

    fn wrap(&self, file: SimFile) -> FaultyFile {
        FaultyFile {
            owner: self.clone(),
            file,
        }
    }
}

impl Dir for Faulty {
    type File = FaultyFile;

    fn list(&self) -> io::Result<Vec<String>> {
        self.check()?;
        self.disk.list()
    }

    fn create(&self, name: &str) -> io::Result<FaultyFile> {
        self.check()?;
        Ok(self.wrap(self.disk.create(name)?))
    }

    fn open(&self, name: &str) -> io::Result<FaultyFile> {
        self.check()?;
        Ok(self.wrap(self.disk.open(name)?))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.check()?;
        self.disk.remove(name)
    }

    fn sync(&self) -> io::Result<()> {
        self.check()?;
        self.disk.sync()
    }

    fn free_space(&self) -> io::Result<u64> {
        self.disk.free_space()
    }
}

impl LogFile for FaultyFile {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.owner.check()?;
        self.file.read_exact_at(buf, offset)
    }

    /// A failed write leaves half of the bytes behind.
    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        if self.owner.fails() {
            self.file.write_all_at(&buf[..buf.len() / 2], offset)?;
            return Err(io::Error::other("injected failure"));
        }
        self.file.write_all_at(buf, offset)
    }

    fn size(&self) -> io::Result<u64> {
        self.owner.check()?;
        self.file.size()
    }

    fn set_size(&self, size: u64) -> io::Result<()> {
        self.owner.check()?;
        self.file.set_size(size)
    }

    /// A failed sync makes the system forget what was pending.
    fn sync(&self) -> io::Result<()> {
        if self.owner.fails() {
            self.owner.disk.fail_sync_after(0);
            let result = self.file.sync();
            self.owner.disk.heal();
            return result;
        }
        self.file.sync()
    }
}

fn open<D: Dir>(dir: D, redo: u64) -> Result<Wal<D>, Error> {
    let mut options = Options::default();
    options.segment_size = 2 * ALIGNMENT;
    Wal::open(dir, DB, Lsn(redo), options)
}

fn put<D: Dir>(wal: &Wal<D>, record: &[u8]) -> Result<Lsn, Error> {
    let lsn = wal.append(record)?;
    wal.wait_durable(lsn)?;
    Ok(lsn)
}

fn read<D: Dir>(wal: &Wal<D>, from: u64) -> Vec<u8> {
    let mut records = Vec::new();
    wal.replay(Lsn(from), |lsn, r| {
        assert_eq!(lsn.0, from + records.len() as u64);
        assert!(r.iter().all(|b| *b == r[0]));
        records.push(r[0]);
        Ok(())
    })
    .unwrap();
    records
}

/// Records 1 to `n`, each in its own batch, two batches per segment.
fn filled(n: u8) -> Disk {
    let disk = Disk::default();
    let wal = open(disk.clone(), 1).unwrap();
    for i in 1..=n {
        put(&wal, &[i; 40]).unwrap();
    }
    wal.close().unwrap();
    disk
}

fn segment(number: u64) -> String {
    format!("{number:016x}.wal")
}

/// Damages one byte that was already on the disk.
fn flip(disk: &Disk, number: u64, at: usize) {
    let mut bytes = disk.contents(&segment(number));
    bytes[at] ^= 0x10;
    disk.set_contents(&segment(number), bytes);
}

fn all_contents(disk: &Disk) -> Vec<(String, Vec<u8>)> {
    let names = disk.names().into_iter();
    names.map(|n| (n.clone(), disk.contents(&n))).collect()
}

/// The log is refused and nothing on the disk changes.
fn assert_refused(disk: &Disk, context: &str) {
    let before = all_contents(disk);
    match open(disk.clone(), 1) {
        Err(Error::Corrupt { .. }) => {}
        Err(e) => panic!("{context}: unexpected error: {e}"),
        Ok(wal) => panic!("{context}: opened with records {:?}", read(&wal, 1)),
    }
    assert!(all_contents(disk) == before, "{context}: the disk changed");
}

/// Recovery stops at each of its operations, by an error or a power cut. The
/// next one must still find everything, and what is written later must last.
#[test]
fn recovery_can_be_interrupted_at_any_operation() {
    let torn_new_segment = filled(5);
    flip(&torn_new_segment, 3, 70);

    let torn_same_segment = filled(4);
    flip(&torn_same_segment, 2, BLOCK + 70);

    let cases = [
        ("new", Disk::default(), 0u8),
        ("clean", filled(3), 3),
        ("torn new segment", torn_new_segment, 4),
        ("torn same segment", torn_same_segment, 3),
    ];
    for (name, start, records) in cases {
        let mut expected: Vec<u8> = (1..=records).collect();
        expected.push(99);
        for fault in [Fault::Once, Fault::Forever] {
            for at in 0.. {
                let mut fired = false;
                for seed in 0..SEEDS {
                    let context = format!("{name}, {fault:?} at {at}, seed {seed}");
                    let mut rng = Rng(seed);
                    let mut disk = start.snapshot();
                    let dir = Faulty::new(disk.clone());
                    dir.arm(Some((at, fault)));
                    let result = open(dir.clone(), 1);
                    fired = dir.fired();
                    if fired {
                        assert!(matches!(result, Err(Error::Io(_))), "{context}");
                    }
                    drop(result);
                    if fault == Fault::Forever {
                        disk = disk.crash(&mut rng);
                    }
                    let wal = open(disk.clone(), 1).unwrap_or_else(|e| panic!("{context}: {e}"));
                    put(&wal, &[99]).unwrap();
                    let after = disk.crash(&mut rng);
                    drop(wal);
                    let wal = open(after, 1).unwrap_or_else(|e| panic!("{context}: {e}"));
                    assert_eq!(read(&wal, 1), expected, "{context}");
                }
                if !fired {
                    // A new log only lists, creates and syncs twice.
                    assert!(at >= 4, "too few operations were tested");
                    break;
                }
            }
        }
    }
}

/// A segment is created only after everything before it is durable. Damage with
/// a later segment, whatever it holds, is refused even if recovery is interrupted.
#[test]
fn damage_before_another_segment_is_refused() {
    let whole = filled(5).contents(&segment(3));
    let mut damaged = whole.clone();
    damaged[70] ^= 1;
    let later = [
        ("empty", Vec::new()),
        ("zeros", vec![0; BLOCK]),
        ("short", whole[..100].to_vec()),
        ("damaged", damaged),
        ("whole", whole),
    ];
    for (name, contents) in later {
        for at in [70, BLOCK + 3, BLOCK + 70] {
            let start = filled(4);
            flip(&start, 2, at);
            start.set_contents(&segment(3), contents.clone());
            assert_refused(&start, &format!("{name}, damage at {at}"));
            for fault in [Fault::Once, Fault::Forever] {
                for step in 0.. {
                    let disk = start.snapshot();
                    let dir = Faulty::new(disk.clone());
                    dir.arm(Some((step, fault)));
                    assert!(open(dir.clone(), 1).is_err());
                    assert_refused(&disk, &format!("{name}, {at}, {fault:?} at {step}"));
                    if !dir.fired() {
                        assert!(step > 5, "too few operations were tested");
                        break;
                    }
                }
            }
        }
    }
}

/// The last two batches were acknowledged and both are damaged. The second one
/// still has its header, so this cannot be a single interrupted write.
#[test]
fn two_damaged_batches_at_the_end_are_refused() {
    for at in 0..64 + 4 + 40 {
        let disk = filled(4);
        flip(&disk, 2, at);
        flip(&disk, 2, BLOCK + 70);
        if (6..8).contains(&at) {
            // The version at the start of a segment has its own error.
            assert!(matches!(open(disk, 1), Err(Error::UnsupportedVersion)));
            continue;
        }
        assert_refused(&disk, &format!("damage at {at}"));
    }
}

/// An unreadable end can be one interrupted batch only up to the largest size.
#[test]
fn an_unreadable_end_larger_than_a_batch_is_refused() {
    const LARGEST: usize = (4 << 20) + BLOCK;
    let disk = filled(2);
    disk.set_contents(&segment(2), vec![0; LARGEST]);
    let wal = open(disk.snapshot(), 1).unwrap();
    assert_eq!(read(&wal, 1), [1, 2]);
    assert!(wal.discarded().is_some());
    disk.set_contents(&segment(2), vec![0; LARGEST + 1]);
    assert_refused(&disk, "one byte more");
}

/// Errors and power cuts at random operations, recovery included, never leave a
/// disk that is refused, because none of them damages acknowledged data.
#[test]
fn failures_without_damage_are_never_refused() {
    for seed in 0..1500 {
        let mut rng = Rng(seed);
        let mut disk = Disk::default();
        let mut acknowledged = 0;
        for round in 0..10 {
            let dir = Faulty::new(disk.clone());
            let fault = [Fault::Once, Fault::Forever][rng.below(2)];
            dir.arm(Some((rng.below(40), fault)));
            if let Ok(wal) = open(dir, 1) {
                for _ in 0..rng.below(8) {
                    let next = wal.next_lsn().0;
                    let len = 1 + rng.below(3 * BLOCK);
                    let Ok(lsn) = wal.append(&vec![next as u8; len]) else {
                        break;
                    };
                    if rng.coin() && wal.wait_durable(lsn).is_ok() {
                        acknowledged = lsn.0;
                    }
                }
                if rng.coin() {
                    disk = disk.crash(&mut rng);
                }
                drop(wal);
            }
            if fault == Fault::Forever {
                disk = disk.crash(&mut rng);
            }
            let wal = open(disk.snapshot(), 1)
                .unwrap_or_else(|e| panic!("seed {seed}, round {round}: {e}"));
            let records = read(&wal, 1);
            assert!(records.len() as u64 >= acknowledged, "seed {seed}");
            assert!(records.iter().zip(1u64..).all(|(r, lsn)| *r == lsn as u8));
        }
    }
}

/// Every step of writing and rotating fails or loses power.
#[test]
fn rotation_can_be_interrupted_at_any_operation() {
    for fault in [Fault::Once, Fault::Forever] {
        for at in 0.. {
            let mut fired = false;
            for seed in 0..SEEDS {
                let context = format!("{fault:?} at {at}, seed {seed}");
                let mut disk = filled(1);
                let dir = Faulty::new(disk.clone());
                let wal = open(dir.clone(), 1).unwrap();
                dir.arm(Some((at, fault)));
                let mut acknowledged = 1;
                for i in 2..=6 {
                    if put(&wal, &[i; 40]).is_err() {
                        break;
                    }
                    acknowledged = i;
                }
                fired = dir.fired();
                if fired {
                    assert!(matches!(wal.append(&[1]), Err(Error::Failed(_))));
                }
                drop(wal);
                if fault == Fault::Forever {
                    disk = disk.crash(&mut Rng(seed));
                }
                let wal = open(disk, 1).unwrap_or_else(|e| panic!("{context}: {e}"));
                let records = read(&wal, 1);
                // Only the record that was not answered may also be there.
                assert!(
                    (acknowledged..=acknowledged + 1).contains(&(records.len() as u8)),
                    "{context}: {acknowledged} acknowledged, found {records:?}"
                );
                assert!(records.iter().copied().eq(1..=records.len() as u8));
            }
            if !fired {
                assert!(at > 10, "too few operations were tested");
                break;
            }
        }
    }
}

/// Power goes out at each step of the removal.
#[test]
fn removal_can_lose_power_at_any_operation() {
    let start = filled(7);
    for at in 0..=6 {
        for seed in 0..SEEDS {
            let disk = start.snapshot();
            let dir = Faulty::new(disk.clone());
            let wal = open(dir.clone(), 1).unwrap();
            dir.arm(Some((at, Fault::Forever)));
            assert_eq!(wal.remove_before(Lsn(7)).is_err(), at < 6);
            let disk = disk.crash(&mut Rng(seed));
            drop(wal);
            let wal = open(disk, 7).unwrap_or_else(|e| panic!("cut at {at}, seed {seed}: {e}"));
            assert_eq!(read(&wal, 7), [7]);
        }
    }
}

/// One step of the removal fails, the caller tries again, and the power goes
/// out during the second attempt. The records from the redo point on are intact,
/// so the log must open.
#[test]
fn removal_can_be_retried_after_an_error() {
    let start = filled(5);
    for failed in 0..4 {
        for cut in 0..=4 {
            for seed in 0..SEEDS {
                let disk = start.snapshot();
                let dir = Faulty::new(disk.clone());
                let wal = open(dir.clone(), 1).unwrap();
                dir.arm(Some((failed, Fault::Once)));
                assert!(wal.remove_before(Lsn(5)).is_err());
                dir.arm(Some((cut, Fault::Forever)));
                let _ = wal.remove_before(Lsn(5));
                let disk = disk.crash(&mut Rng(seed));
                drop(wal);
                let wal = open(disk, 5).unwrap_or_else(|e| {
                    panic!("operation {failed} failed, power cut at {cut}, seed {seed}: {e}")
                });
                assert_eq!(read(&wal, 5), [5]);
            }
        }
    }
}

/// Readers that start at or after the redo point never notice the removal of
/// older segments, nor the writes going on at the same time.
#[test]
fn append_replay_and_removal_run_together() {
    const RECORDS: u64 = 3000;
    let disk = Disk::default();
    let wal = open(disk.clone(), 1).unwrap();
    // Where new readers start, and where each running one did. Removal stops at
    // the oldest of them.
    let positions = Mutex::new((1u64, [u64::MAX; 3]));
    let done = AtomicBool::new(false);

    let (replays, removed) = thread::scope(|s| {
        let readers: Vec<_> = (0..3)
            .map(|reader| {
                let (wal, positions, done) = (&wal, &positions, &done);
                s.spawn(move || {
                    let mut replays = 0;
                    while !done.load(Ordering::Acquire) {
                        let from = {
                            let mut positions = positions.lock().unwrap();
                            positions.1[reader] = positions.0;
                            positions.0
                        };
                        let end = wal.durable_end().0;
                        let mut next = from;
                        wal.replay(Lsn(from), |lsn, r| {
                            assert_eq!(lsn.0, next);
                            next += 1;
                            assert_eq!(r, lsn.0.to_le_bytes());
                            Ok(())
                        })
                        .unwrap();
                        assert!(next >= end, "durable records were left out");
                        positions.lock().unwrap().1[reader] = u64::MAX;
                        replays += 1;
                    }
                    replays
                })
            })
            .collect();
        let remover = s.spawn(|| {
            let mut removed = 0;
            while !done.load(Ordering::Acquire) {
                let recent = wal.durable_end().0.saturating_sub(20).max(1);
                let target = {
                    let mut positions = positions.lock().unwrap();
                    let oldest_reader = positions.1.into_iter().min().unwrap();
                    positions.0 = recent;
                    recent.min(oldest_reader)
                };
                // Readers from this point on run during the removal.
                removed += wal.remove_before(Lsn(target)).unwrap();
            }
            removed
        });
        let writers: Vec<_> = (0..2)
            .map(|_| {
                s.spawn(|| {
                    // The position is only known after appending, so writers take turns.
                    static TURN: Mutex<()> = Mutex::new(());
                    loop {
                        let turn = TURN.lock().unwrap();
                        let next = wal.next_lsn();
                        if next.0 > RECORDS {
                            return;
                        }
                        assert_eq!(wal.append(&next.0.to_le_bytes()).unwrap(), next);
                        drop(turn);
                        wal.wait_durable(next).unwrap();
                    }
                })
            })
            .collect();
        let writers: Vec<_> = writers.into_iter().map(|w| w.join()).collect();
        done.store(true, Ordering::Release);
        for writer in writers {
            writer.unwrap();
        }
        let replays: usize = readers.into_iter().map(|r| r.join().unwrap()).sum();
        (replays, remover.join().unwrap())
    });
    assert!(
        replays > 20 && removed > 20,
        "little ran together: {replays} replays, {removed} removals"
    );

    let redo = positions.into_inner().unwrap().0;
    wal.close().unwrap();
    let wal = open(disk, redo).unwrap();
    let mut next = redo;
    wal.replay(Lsn(redo), |lsn, r| {
        assert_eq!(lsn.0, next);
        next += 1;
        assert_eq!(r, lsn.0.to_le_bytes());
        Ok(())
    })
    .unwrap();
    assert_eq!(next, RECORDS + 1);
}

/// With the next batch full, `append` waits. It goes on when the disk does, and
/// gets an error if the disk fails.
#[test]
fn append_waits_while_the_next_batch_is_full() {
    for fails in [false, true] {
        let disk = Disk::default();
        let wal = Arc::new(open(disk.clone(), 1).unwrap());
        disk.hold_syncs();
        wal.append(&[1]).unwrap();
        disk.wait_for_held_sync();
        // With its prefix, a fourth record of this size does not fit in 4 MiB.
        for i in 2..=4 {
            wal.append(&vec![i; MAX_RECORD]).unwrap();
        }
        if fails {
            disk.fail_sync_after(0);
        }
        let (sender, appended) = mpsc::channel();
        let blocked = thread::spawn({
            let wal = Arc::clone(&wal);
            move || sender.send(wal.append(&vec![5; MAX_RECORD])).unwrap()
        });
        assert!(appended.recv_timeout(Duration::from_millis(100)).is_err());
        // A smaller record still fits.
        assert_eq!(wal.append(&[6]).unwrap(), Lsn(5));

        disk.release_syncs();
        let result = appended.recv_timeout(Duration::from_secs(10)).unwrap();
        blocked.join().unwrap();
        if fails {
            assert!(matches!(result, Err(Error::Failed(_))));
            continue;
        }
        assert_eq!(result.unwrap(), Lsn(6));
        wal.wait_durable(Lsn(6)).unwrap();
        assert_eq!(read(&wal, 1), [1, 2, 3, 4, 6, 5]);
        drop(wal);
        assert_eq!(read(&open(disk, 1).unwrap(), 1), [1, 2, 3, 4, 6, 5]);
    }
}

/// Batches that end exactly at a block or at the end of a segment, or one byte
/// away from it.
#[test]
fn sizes_around_block_and_segment_limits() {
    const OVERHEAD: usize = 64 + 4;
    for blocks in 1..=3 {
        for (extra, expected) in [(-1i64, blocks), (0, blocks), (1, blocks + 1)] {
            let disk = Disk::default();
            let wal = open(disk.clone(), 1).unwrap();
            let len = (blocks * BLOCK - OVERHEAD) as i64 + extra;
            put(&wal, &vec![1; len as usize]).unwrap();
            assert_eq!(wal.disk_size(), (expected * BLOCK) as u64);
            put(&wal, &[2]).unwrap();
            let segments = if expected == 1 { 1 } else { 2 };
            assert_eq!(disk.names().len(), segments, "{blocks} blocks, {extra}");
            wal.close().unwrap();
            assert_eq!(read(&open(disk, 1).unwrap(), 1), [1, 2]);
        }
    }
}
