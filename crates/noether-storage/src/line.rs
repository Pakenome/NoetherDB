//! A line where each one gets its turn in the order it came.
//!
//! A lock alone has no order: a thread that just had its turn can take it again before one
//! that was already waiting, for as long as it insists.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, PoisonError};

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
    /// Of its own, so that the end of a turn only wakes the next one.
    called: Arc<Condvar>,
}

/// The turn passes to the next one when this is dropped, also after an error or a panic.
pub(crate) struct Turn<'a>(&'a Line);

impl Line {
    /// Waits for those that came before.
    pub fn wait(&self) -> Turn<'_> {
        self.enter(false)
    }

    /// Waits for the turn in progress, and for one more at most. For a single thread, since
    /// several of them wait for each other too.
    pub fn wait_ahead(&self) -> Turn<'_> {
        self.enter(true)
    }

    fn enter(&self, ahead: bool) -> Turn<'_> {
        let mut state = lock(&self.state);
        let number = state.next;
        state.next += 1;
        if state.current.is_none() {
            state.current = Some(number);
            state.was_ahead = ahead;
            return Turn(self);
        }
        let called = Arc::new(Condvar::new());
        let place = Place {
            number,
            called: Arc::clone(&called),
        };
        match ahead {
            true => state.ahead.push_back(place),
            false => state.waiting.push_back(place),
        }
        while state.current != Some(number) {
            state = called.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
        Turn(self)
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
            place.called.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::mpsc::channel;
    use std::thread;
    use std::time::Duration;

    use super::*;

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
            let first = line.wait();
            for (i, name) in names.chars().enumerate() {
                let (line, order) = (&line, &order);
                scope.spawn(move || {
                    let _turn = match name {
                        'a' => line.wait_ahead(),
                        _ => line.wait(),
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
            let turn = line.wait();
            scope.spawn(|| {
                let _turn = line.wait();
                tell.send("waited").unwrap();
            });
            while line.len() == 0 {
                thread::sleep(Duration::from_millis(1));
            }
            drop(turn);
            let _turn = line.wait();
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
            let turn = line.wait();
            let next = scope.spawn(|| drop(line.wait()));
            while line.len() == 0 {
                thread::sleep(Duration::from_millis(1));
            }
            let result = catch_unwind(AssertUnwindSafe(|| {
                let _turn = turn;
                panic!("injected panic");
            }));
            assert!(result.is_err());
            next.join().unwrap();
        });
        drop(line.wait());
    }
}
