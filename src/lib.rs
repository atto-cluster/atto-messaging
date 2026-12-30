//! One window per mailbox. Epochs are issued by the ownership authority.
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct Ticket { pub epoch: u64, pub sequence: u64 }

#[derive(Debug, PartialEq, Eq)]
pub enum Error { Full, Stale, Exhausted }

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Window {
    epoch: u64,
    last: u64,
    slots: usize,
    remaining: usize,
    pending: BTreeMap<u64, usize>,
}

impl Window {
    pub fn new(epoch: u64, slots: usize, bytes: usize) -> Self {
        Self { epoch, last: 0, slots, remaining: bytes, pending: BTreeMap::new() }
    }
    pub fn available(&self) -> (usize, usize) {
        (self.slots - self.pending.len(), self.remaining)
    }
    pub fn reserve(&mut self, epoch: u64, bytes: usize) -> Result<Ticket, Error> {
        if epoch != self.epoch { return Err(Error::Stale); }
        if self.pending.len() == self.slots || bytes > self.remaining { return Err(Error::Full); }
        let sequence = self.last.checked_add(1).ok_or(Error::Exhausted)?;
        self.last = sequence;
        self.remaining -= bytes;
        self.pending.insert(sequence, bytes);
        Ok(Ticket { epoch, sequence })
    }
    /// Call only after the associated storage is released, including cancellation.
    pub fn settle(&mut self, ticket: Ticket) -> bool {
        if ticket.epoch != self.epoch { return false; }
        if let Some(bytes) = self.pending.remove(&ticket.sequence) {
            self.remaining += bytes;
            true
        } else { false }
    }
    pub fn advance(&mut self, epoch: u64) -> Result<(), Error> {
        if epoch <= self.epoch { return Err(Error::Stale); }
        if !self.pending.is_empty() { return Err(Error::Full); }
        self.epoch = epoch;
        self.last = 0;
        Ok(())
    }
}

#[test]
fn delayed_ack_cannot_release_reused_sequence() {
    let mut w = Window::new(1, 1, 5);
    let a = w.reserve(1, 5).unwrap();
    assert_eq!(w.advance(2), Err(Error::Full));
    assert_eq!(w.reserve(1, 0), Err(Error::Full));
    assert!(w.settle(a));
    assert!(!w.settle(a));
    w.advance(2).unwrap();
    let b = w.reserve(2, 4).unwrap();
    assert!(!w.settle(a));
    assert_eq!(w.available(), (0, 1));
    assert!(w.settle(b));
    assert_eq!(w.available(), (1, 5));
    w.last = u64::MAX;
    assert_eq!(w.reserve(2, 1), Err(Error::Exhausted));
    assert_eq!(w.available(), (1, 5));
}

pub mod mailbox;


pub mod credits;
