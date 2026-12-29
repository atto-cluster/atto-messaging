//! A bounded single-consumer mailbox. Tickets remain charged while a job executes.
use super::{Error, Ticket, Window};
use std::sync::{
    mpsc::{self, Receiver, SyncSender},
    Arc, Mutex,
};
struct Permit(Arc<Mutex<Window>>, Ticket);
impl Drop for Permit {
    fn drop(&mut self) {
        assert!(self.0.lock().unwrap().settle(self.1));
    }
}
struct Job<T, R> {
    input: T,
    reply: SyncSender<R>,
    _permit: Permit,
}
pub struct Mailbox<T, R> {
    window: Arc<Mutex<Window>>,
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
        let window = Arc::new(Mutex::new(Window::new(epoch, slots, bytes)));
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
            .lock()
            .unwrap()
            .reserve(epoch, bytes)
            .map_err(Refused::Admission)?;
        let (reply, rx) = mpsc::sync_channel(1);
        self.tx
            .try_send(Job {
                input,
                reply,
                _permit: Permit(self.window.clone(), ticket),
            })
            .map_err(|_| Refused::Stopped)?;
        Ok(rx)
    }
    pub fn available(&self) -> (usize, usize) {
        self.window.lock().unwrap().available()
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
