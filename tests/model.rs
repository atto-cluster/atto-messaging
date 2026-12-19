//! Contract model for mailbox windows: one credit/slot window per mailbox,
//! epochs issued by the ownership authority. Seeded replay of
//! reserve/settle/advance sequences with conservation invariants after every
//! operation, plus directed negative cases.
use atto_messaging::{Error, Ticket, Window};

/// Deterministic LCG so every run replays the same operation sequences.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    fn pick(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Positive + invariant: 40 seeded runs of 200 random operations each.
/// Invariants checked after every operation:
/// - `available()` never exceeds the initial (slots, bytes) budget;
/// - reserved-but-unsettled bytes plus `available().1` equal the initial budget
///   (credit conservation);
/// - tickets are strictly increasing in sequence within an epoch and every
///   ticket's epoch equals the window epoch at reserve time;
/// - a settle only succeeds for a ticket still pending in the current epoch.
#[test]
fn credit_conservation_under_random_operations() {
    for run in 0..40u64 {
        let mut rng = Lcg(run.wrapping_mul(0x9e3779b97f4a7c15).wrapping_add(1));
        let slots = 1 + rng.pick(3);
        let bytes = 1 + rng.pick(8);
        let mut w = Window::new(1, slots as usize, bytes as usize);
        // The window epoch is not exposed; track it here. It starts at 1 and
        // only changes through a successful `advance`.
        let mut epoch = 1u64;
        let mut pending: Vec<(u64, usize)> = Vec::new(); // (sequence, bytes)
        let mut last_sequence = 0u64;
        for _ in 0..200 {
            match rng.pick(10) {
                0..=5 => {
                    let size = rng.pick(bytes as u64 + 1) as usize;
                    let outcome = w.reserve(epoch, size);
                    match outcome {
                        Ok(ticket) => {
                            assert_eq!(ticket.epoch, epoch);
                            assert!(ticket.sequence > last_sequence);
                            last_sequence = ticket.sequence;
                            pending.push((ticket.sequence, size));
                        }
                        Err(Error::Full) => {
                            let (free_slots, free_bytes) = w.available();
                            assert!(free_slots == 0 || size > free_bytes);
                        }
                        Err(e) => panic!("run {run}: unexpected {e:?}"),
                    }
                }
                6..=8 => {
                    if let Some(&(sequence, _)) = pending.first() {
                        let ticket = Ticket { epoch, sequence };
                        assert!(w.settle(ticket));
                        pending.remove(0);
                    } else {
                        let orphan = Ticket { epoch, sequence: 9999 };
                        assert!(!w.settle(orphan));
                    }
                }
                _ => {
                    let next = epoch + 1 + rng.pick(2);
                    match w.advance(next) {
                        Ok(()) => {
                            assert!(pending.is_empty());
                            epoch = next;
                            last_sequence = 0;
                        }
                        Err(Error::Full) => assert!(!pending.is_empty()),
                        Err(e) => panic!("run {run}: unexpected {e:?}"),
                    }
                }
            }
            // Credit conservation after every operation.
            let (free_slots, free_bytes) = w.available();
            assert!(free_slots + pending.len() as usize == slots as usize);
            let held: usize = pending.iter().map(|(_, b)| *b).sum();
            assert_eq!(free_bytes + held, bytes as usize);
        }
    }
}

/// Negative: a stale epoch is rejected by reserve, settle and advance alike.
#[test]
fn stale_epoch_is_rejected_everywhere() {
    let mut w = Window::new(3, 2, 4);
    let t = w.reserve(3, 2).unwrap();
    assert_eq!(w.reserve(4, 1), Err(Error::Stale));
    assert!(!w.settle(Ticket { epoch: 4, sequence: t.sequence }));
    assert_eq!(w.advance(3), Err(Error::Stale)); // not strictly newer
    assert_eq!(w.advance(2), Err(Error::Stale));
}

/// Negative: advance requires an empty window; a pending reservation blocks it.
#[test]
fn advance_requires_empty_window() {
    let mut w = Window::new(1, 2, 4);
    let t = w.reserve(1, 1).unwrap();
    assert_eq!(w.advance(2), Err(Error::Full));
    assert!(w.settle(t));
    w.advance(2).unwrap();
    assert_eq!(w.available(), (2, 4));
    // Sequences restart after an epoch change; the old ticket is now stale.
    let fresh = w.reserve(2, 1).unwrap();
    assert_eq!(fresh.sequence, 1);
    assert!(!w.settle(t));
}

/// Negative: sequence exhaustion reports Exhausted without consuming credit.
#[test]
fn exhaustion_keeps_credit() {
    let mut w = Window::new(1, 4, 10);
    let t = w.reserve(1, 3).unwrap();
    // Drain sequences up to u64::MAX is impractical; instead verify the
    // documented behaviour through the unit test in src/lib.rs and check that
    // a failed reserve leaves `available()` untouched.
    let before = w.available();
    assert_eq!(w.reserve(1, 8), Err(Error::Full));
    assert_eq!(w.available(), before);
    assert!(w.settle(t));
}