//! A line where each one gets its turn to ask in the order it came, unless the answer to
//! another one is enough for it.
//!
//! A lock alone has no order: a thread that just had its turn can take it again before one
//! that was already waiting, for as long as it insists.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Instant;

use crate::pager::lock;

#[derive(Default)]
pub(crate) struct Line {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The turn passes from one place straight to another, so this is only `None` with
    /// nobody waiting.
    current: Option<u64>,
    next: u64,
    waiting: VecDeque<Place>,
    /// Those that go ahead of the others.
    ahead: VecDeque<Place>,
    /// Whether the last turn was of one of these. Then the next one is not, or the others
    /// could wait forever.
    was_ahead: bool,
}

struct Place {
    number: u64,
    /// The least that is enough for it.
    floor: u64,
    /// Only the answer to a question that began later is of use to it.
    came: Instant,
    call: Arc<Call>,
}

/// Of one place only, so that the end of a turn does not wake the others.
#[derive(Default)]
struct Call {
    changed: Condvar,
    /// Set when it left the line, with the answer. Then it never gets a turn.
    enough: OnceLock<u64>,
}

/// The turn passes to the next one when this is dropped, also after an error or a panic.
pub(crate) struct Turn<'a>(&'a Line);

/// What one gets after it waited.
pub(crate) enum Waited<'a> {
    Turn(Turn<'a>),
    /// Another one asked after this one `came`, and the answer was at least its `floor`.
    Enough(u64),
}

/// Before an answer becomes known. Nobody comes or goes meanwhile.
pub(crate) struct Answering<'a>(MutexGuard<'a, State>);

impl Line {
    /// Waits for those that came before, or for an answer that is enough.
    pub fn wait(&self, floor: u64, came: Instant) -> Waited<'_> {
        self.enter(false, floor, came)
    }

    /// Waits for the turn in progress, and for one more at most. For a single thread, since
    /// several of them wait for each other too.
    pub fn wait_ahead(&self, came: Instant) -> Turn<'_> {
        match self.enter(true, u64::MAX, came) {
            Waited::Turn(turn) => turn,
            Waited::Enough(_) => unreachable!("only those in `waiting` leave the line"),
        }
    }

    /// Whoever has the turn calls this before it makes the answer known.
    pub fn answer(&self) -> Answering<'_> {
        Answering(lock(&self.state))
    }

    fn enter(&self, ahead: bool, floor: u64, came: Instant) -> Waited<'_> {
        let mut state = lock(&self.state);
        let number = state.next;
        state.next += 1;
        if state.current.is_none() {
            state.current = Some(number);
            state.was_ahead = ahead;
            return Waited::Turn(Turn(self));
        }
        let call = Arc::new(Call::default());
        let place = Place {
            number,
            floor,
            came,
            call: Arc::clone(&call),
        };
        match ahead {
            true => state.ahead.push_back(place),
            false => state.waiting.push_back(place),
        }
        while state.current != Some(number) {
            if let Some(left) = call.enough.get() {
                return Waited::Enough(*left);
            }
            let wait = call.changed.wait(state);
            state = wait.unwrap_or_else(PoisonError::into_inner);
        }
        Waited::Turn(Turn(self))
    }
}

impl Answering<'_> {
    /// Takes those for whom this answer is enough out of the line. The others keep their
    /// order, and do not wake up. `asked` is when the question began.
    pub fn is(mut self, left: u64, asked: Instant) {
        let mut leaving = Vec::new();
        self.0.waiting.retain(|place| {
            let leaves = place.came < asked && place.floor <= left;
            if leaves {
                let _ = place.call.enough.set(left);
                leaving.push(Arc::clone(&place.call));
            }
            !leaves
        });
        drop(self);
        leaving.iter().for_each(|call| call.changed.notify_one());
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut guard = lock(&self.0.state);
        let state = &mut *guard;
        let goes_ahead = !state.ahead.is_empty() && (!state.was_ahead || state.waiting.is_empty());
        let next = match goes_ahead {
            true => state.ahead.pop_front(),
            false => state.waiting.pop_front(),
        };
        state.was_ahead = goes_ahead;
        state.current = next.as_ref().map(|place| place.number);
        drop(guard);
        if let Some(place) = next {
            place.call.changed.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::sync::mpsc::channel;
    use std::thread;
    use std::time::Duration;

    use super::*;

    /// Its own turn, whatever the answers to the others.
    fn turn(line: &Line) -> Turn<'_> {
        match line.wait(u64::MAX, Instant::now()) {
            Waited::Turn(turn) => turn,
            Waited::Enough(left) => panic!("{left} is not enough"),
        }
    }

    fn wait_for(line: &Line, len: usize) {
        while line.len() < len {
            thread::sleep(Duration::from_millis(1));
        }
    }

    impl Line {
        fn len(&self) -> usize {
            let state = lock(&self.state);
            state.waiting.len() + state.ahead.len()
        }
    }

    /// Fails if this does not end, instead of waiting for it.
    fn must_end<T: Send + 'static>(run: impl FnOnce() -> T + Send + 'static) -> T {
        let (tell, told) = channel();
        thread::spawn(move || tell.send(run()));
        let result = told.recv_timeout(Duration::from_secs(60));
        result.expect("a turn never came")
    }

    /// The order in which these get their turn, when all came during the turn of another
    /// one. An `a` goes ahead.
    fn order(names: &'static str) -> String {
        must_end(|| order_of(names))
    }

    fn order_of(names: &str) -> String {
        let line = Line::default();
        let order = Mutex::new(String::new());
        thread::scope(|scope| {
            let first = turn(&line);
            for (i, name) in names.chars().enumerate() {
                let (line, order) = (&line, &order);
                scope.spawn(move || {
                    let _turn = match name {
                        'a' => line.wait_ahead(Instant::now()),
                        _ => turn(line),
                    };
                    lock(order).push(name);
                });
                while line.len() <= i {
                    thread::sleep(Duration::from_millis(1));
                }
            }
            drop(first);
        });
        assert_eq!(line.len(), 0);
        assert!(lock(&line.state).current.is_none());
        order.into_inner().unwrap()
    }

    #[test]
    fn turns_come_in_order() {
        assert_eq!(order("123456789"), "123456789");
    }

    #[test]
    fn at_most_one_goes_ahead_each_time() {
        assert_eq!(order("123a"), "a123");
        assert_eq!(order("123aaa"), "a1a2a3");
        assert_eq!(order("1aaa"), "a1aa");
    }

    /// The one that insists comes back before the end of its turn is noticed by others.
    #[test]
    fn one_that_insists_goes_to_the_end() {
        must_end(insist);
    }

    fn insist() {
        let line = Line::default();
        let (tell, told) = channel();
        thread::scope(|scope| {
            let held = turn(&line);
            scope.spawn(|| {
                let _turn = turn(&line);
                tell.send("waited").unwrap();
            });
            while line.len() == 0 {
                thread::sleep(Duration::from_millis(1));
            }
            drop(held);
            let _turn = turn(&line);
            tell.send("insisted").unwrap();
        });
        assert_eq!(told.recv().unwrap(), "waited");
    }

    #[test]
    fn a_panic_passes_the_turn_on() {
        must_end(panic_in_a_turn);
    }

    fn panic_in_a_turn() {
        let line = Line::default();
        thread::scope(|scope| {
            let held = turn(&line);
            let next = scope.spawn(|| drop(turn(&line)));
            while line.len() == 0 {
                thread::sleep(Duration::from_millis(1));
            }
            let result = catch_unwind(AssertUnwindSafe(|| {
                let _turn = held;
                panic!("injected panic");
            }));
            assert!(result.is_err());
            next.join().unwrap();
        });
        drop(turn(&line));
    }

    /// Those with an even number want 10 and the others 20.
    #[test]
    fn only_those_with_enough_leave_and_the_others_keep_their_order() {
        must_end(|| {
            let line = Line::default();
            let events = Mutex::new(Vec::new());
            thread::scope(|scope| {
                let held = turn(&line);
                let old = Instant::now();
                for i in 0..8u64 {
                    let (line, events) = (&line, &events);
                    scope.spawn(move || {
                        let floor = 10 + 10 * (i % 2);
                        match line.wait(floor, Instant::now()) {
                            Waited::Enough(left) => lock(events).push((i, Some(left))),
                            Waited::Turn(_turn) => lock(events).push((i, None)),
                        }
                    });
                    wait_for(line, i as usize + 1);
                }
                let after = Instant::now() + Duration::from_millis(1);
                // Not enough for any, and enough for all but from before they came.
                line.answer().is(9, after);
                line.answer().is(100, old);
                thread::sleep(Duration::from_millis(50));
                assert_eq!(line.len(), 8);
                assert!(lock(&events).is_empty());
                line.answer().is(19, after);
                assert_eq!(line.len(), 4);
                while lock(&events).len() < 4 {
                    thread::sleep(Duration::from_millis(1));
                }
                assert!(lock(&line.state).current.is_some());
                drop(held);
            });
            let mut events = events.into_inner().unwrap();
            // Those that left did it at the same time.
            events[..4].sort_unstable();
            let left = [0, 2, 4, 6].map(|i| (i, Some(19)));
            assert_eq!(events[..4], left);
            assert_eq!(events[4..], [1, 3, 5, 7].map(|i| (i, None)));
            assert!(lock(&line.state).current.is_none());
        });
    }

    /// One leaves the line right before, or right after, the turn passes on.
    #[test]
    fn leaving_does_not_take_the_turn_away() {
        must_end(|| {
            let line = Line::default();
            let (enough, turns) = (AtomicUsize::new(0), AtomicUsize::new(0));
            thread::scope(|scope| {
                for t in 0..8u64 {
                    let (line, enough, turns) = (&line, &enough, &turns);
                    scope.spawn(move || {
                        for _ in 0..2000 {
                            match line.wait(t % 3, Instant::now()) {
                                Waited::Enough(left) => {
                                    assert!(left >= t % 3);
                                    enough.fetch_add(1, Relaxed);
                                }
                                Waited::Turn(_turn) => {
                                    turns.fetch_add(1, Relaxed);
                                    let asked = Instant::now();
                                    thread::yield_now();
                                    line.answer().is(t % 2, asked);
                                }
                            }
                        }
                    });
                }
            });
            let (enough, turns) = (enough.into_inner(), turns.into_inner());
            println!("{enough} left, {turns} turns");
            assert!(enough + turns == 16_000 && enough > 0);
            assert_eq!(line.len(), 0);
            assert!(lock(&line.state).current.is_none());
        });
    }
}
