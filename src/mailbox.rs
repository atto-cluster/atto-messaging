//! A bounded single-consumer mailbox. Tickets remain charged while a job executes.
use super::{Error, Ticket, Window};
use std::sync::{
    mpsc::{self, Receiver, SyncSender},
    Arc, Condvar, Mutex,
};
struct Budget {
    state: Mutex<Window>,
    released: Condvar,
}
struct Permit(Arc<Budget>, Ticket);
impl Drop for Permit {
    fn drop(&mut self) {
        assert!(self.0.state.lock().unwrap().settle(self.1));
        self.0.released.notify_all();
    }
}
struct Job<T, R> {
    input: T,
    reply: SyncSender<R>,
    _permit: Permit,
}
pub struct Mailbox<T, R> {
    window: Arc<Budget>,
    tx: SyncSender<Job<T, R>>,
}
#[derive(Debug, PartialEq)]
pub enum Refused {
    Admission(Error),
    Stopped,
}
impl<T: Send + 'static, R: Send + 'static> Mailbox<T, R> {
    pub fn start(
        epoch: u64,
        slots: usize,
        bytes: usize,
        mut handle: impl FnMut(T) -> R + Send + 'static,
    ) -> (Self, std::thread::JoinHandle<()>) {
        let window = Arc::new(Budget {
            state: Mutex::new(Window::new(epoch, slots, bytes)),
            released: Condvar::new(),
        });
        let (tx, rx) = mpsc::sync_channel::<Job<T, R>>(slots);
        let worker = std::thread::spawn(move || {
            for Job {
                input,
                reply,
                _permit,
            } in rx
            {
                let result = handle(input);
                drop(_permit);
                let _ = reply.send(result);
            }
        });
        (Self { window, tx }, worker)
    }
    pub fn submit(&self, epoch: u64, bytes: usize, input: T) -> Result<Receiver<R>, Refused> {
        let ticket = self
            .window
            .state
            .lock()
            .unwrap()
            .reserve(epoch, bytes)
            .map_err(Refused::Admission)?;
        self.reservation(ticket).commit(input)
    }
    fn reservation(&self, ticket: Ticket) -> Reservation<'_, T, R> {
        Reservation {
            permit: Permit(self.window.clone(), ticket),
            tx: &self.tx,
        }
    }
    /// Wait on receiver capacity. No work is enqueued until commit. Dropping
    /// a reservation releases credit even on disconnect or cancellation.
    pub fn reserve_until(
        &self,
        epoch: u64,
        bytes: usize,
        deadline: std::time::Instant,
    ) -> Result<Reservation<'_, T, R>, Refused> {
        let mut window = self.window.state.lock().unwrap();
        loop {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return Err(Refused::Admission(Error::Full));
            }
            match window.reserve(epoch, bytes) {
                Ok(t) => return Ok(self.reservation(t)),
                Err(Error::Full) => {
                    window = self
                        .window
                        .released
                        .wait_timeout(window, remaining)
                        .unwrap()
                        .0;
                }
                Err(e) => return Err(Refused::Admission(e)),
            }
        }
    }
    pub fn available(&self) -> (usize, usize) {
        self.window.state.lock().unwrap().available()
    }
}
#[test]
fn running_and_abandoned_work_remain_charged() {
    let (release, gate) = mpsc::channel();
    let (m, worker) = Mailbox::start(3, 2, 8, move |i: u8| {
        gate.recv().unwrap();
        i
    });
    drop(m.submit(3, 7, 1).unwrap());
    assert_eq!(
        m.submit(3, 2, 2).unwrap_err(),
        Refused::Admission(Error::Full)
    );
    let result = m.submit(3, 1, 3).unwrap();
    assert_eq!(m.available(), (0, 0));
    assert!(m.submit(3, 0, 4).is_err());
    release.send(()).unwrap();
    release.send(()).unwrap();
    assert_eq!(result.recv().unwrap(), 3);
    assert_eq!(m.available(), (2, 8));
    drop(m);
    worker.join().unwrap();
}

pub struct Reservation<'a, T, R> {
    permit: Permit,
    tx: &'a SyncSender<Job<T, R>>,
}
impl<T, R> Reservation<'_, T, R> {
    pub fn commit(self, input: T) -> Result<Receiver<R>, Refused> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.tx
            .try_send(Job {
                input,
                reply,
                _permit: self.permit,
            })
            .map_err(|_| Refused::Stopped)?;
        Ok(rx)
    }
}
#[test]
fn reservation_wakes_on_cancel_and_times_out_without_charging() {
    use std::time::{Duration, Instant};
    let (m, w) = Mailbox::start(1, 1, 8, |x: u64| x);
    let first = m
        .reserve_until(1, 8, Instant::now() + Duration::from_secs(1))
        .unwrap();
    assert!(m
        .reserve_until(1, 8, Instant::now() + Duration::from_millis(5))
        .is_err());
    assert_eq!(m.available(), (0, 0));
    std::thread::scope(|s| {
        let wait = s.spawn(|| {
            m.reserve_until(1, 8, Instant::now() + Duration::from_secs(2))
                .unwrap()
                .commit(5)
                .unwrap()
                .recv()
                .unwrap()
        });
        drop(first);
        assert_eq!(wait.join().unwrap(), 5);
    });
    assert_eq!(m.available(), (1, 8));
    drop(m);
    w.join().unwrap();
}
