//! Process-local proposal credits shared across protocol versions. A permit
//! owns its charge until the final consumer drops it, even across term changes.
use crate::{Error, Ticket, Window};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Instant;

struct State {
    leader: Option<u64>,
    window: Window,
}

pub struct Credits {
    state: Mutex<State>,
    changed: Condvar,
}

pub struct Permit(Arc<Credits>, Ticket);

impl Drop for Permit {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap();
        assert!(state.window.settle(self.1));
        self.0.changed.notify_all();
    }
}

impl Credits {
    pub fn new(slots: usize, bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                leader: None,
                // One physical pool for the entire lifetime of this process.
                window: Window::new(1, slots, bytes),
            }),
            changed: Condvar::new(),
        })
    }

    /// Called by the consensus loop. Waiters must recheck authority on wake.
    pub fn publish(&self, term: Option<u64>) {
        let mut state = self.state.lock().unwrap();
        if state.leader != term {
            state.leader = term;
            self.changed.notify_all();
        }
    }

    /// None is nonblocking. The caller must fence again before proposing.
    pub fn acquire(
        self: &Arc<Self>,
        term: u64,
        bytes: usize,
        until: Option<Instant>,
    ) -> Result<Permit, Error> {
        let mut state = self.state.lock().unwrap();
        loop {
            if term == 0 || state.leader != Some(term) {
                return Err(Error::Stale);
            }
            let wait = until.map(|end| end.saturating_duration_since(Instant::now()));
            if wait.is_some_and(|d| d.is_zero()) {
                return Err(Error::Full);
            }
            match state.window.reserve(1, bytes) {
                Ok(ticket) => return Ok(Permit(self.clone(), ticket)),
                Err(Error::Full) if wait.is_some() => {
                    state = self.changed.wait_timeout(state, wait.unwrap()).unwrap().0;
                }
                Err(e) => return Err(e),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{thread, time::Duration};

    #[test]
    fn old_permits_cannot_free_new_work() {
        let c = Credits::new(2, 16);
        assert!(matches!(c.acquire(1, 8, None), Err(Error::Stale)));
        c.publish(Some(1));
        let old = c.acquire(1, 8, None).unwrap();
        c.publish(Some(2));
        let new = c.acquire(2, 8, None).unwrap();
        assert!(matches!(c.acquire(2, 1, None), Err(Error::Full)));
        drop(old);
        assert!(matches!(c.acquire(2, 9, None), Err(Error::Full)));
        let _last = c.acquire(2, 8, None).unwrap();
        assert!(matches!(c.acquire(2, 8, None), Err(Error::Full)));
        drop(new);
        assert!(matches!(c.acquire(2, 8, Some(Instant::now())), Err(Error::Full)));
    }

    #[test]
    fn waiters_observe_release_and_loss_of_leadership() {
        let c = Credits::new(1, 8);
        c.publish(Some(7));
        let held = c.acquire(7, 8, None).unwrap();
        let waiter = || {
            let clone = c.clone();
            thread::spawn(move || clone.acquire(7, 8, Some(Instant::now() + Duration::from_secs(2))))
        };
        let blocked = waiter();
        drop(held);
        let _next = blocked.join().unwrap().unwrap();
        let stale = waiter();
        c.publish(None);
        assert!(matches!(stale.join().unwrap(), Err(Error::Stale)));
    }
}
