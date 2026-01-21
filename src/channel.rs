use std::{
    sync::{
        Arc, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use crossbeam_channel::{
    Receiver, RecvError, RecvTimeoutError, SendError, Sender, TryRecvError, bounded,
};
use crossbeam_queue::ArrayQueue;

#[derive(Debug)]
struct SenderAlive {
    count: AtomicUsize,
    ready_tx: Sender<()>,
}

#[derive(Debug)]
struct ReceiverAlive;

/// Shared ring-buffer state for the sender/receiver halves.
#[derive(Debug)]
struct Shared<T> {
    queue: ArrayQueue<T>,
    ready_rx: Receiver<()>,
}

/// Sender half of the ring-buffer channel.
///
/// Sends never block. When the buffer is full, the oldest item is evicted.
///
/// ```rust
/// use crossbeam_ring_channel::ring_bounded;
///
/// let (tx, rx) = ring_bounded::<i32>(2);
/// tx.send(1).unwrap();
/// tx.send(2).unwrap();
/// tx.send(3).unwrap();
///
/// assert_eq!(rx.recv().unwrap(), 2);
/// assert_eq!(rx.recv().unwrap(), 3);
/// ```
#[derive(Debug)]
pub struct RingSender<T> {
    shared: Arc<Shared<T>>,
    receiver_alive: Weak<ReceiverAlive>,
    sender_alive: Arc<SenderAlive>,
}

/// Receiver half of the ring-buffer channel.
///
/// Receives block until a message is available or all senders are dropped.
///
/// ```rust
/// use crossbeam_ring_channel::ring_bounded;
///
/// let (tx, rx) = ring_bounded::<i32>(1);
/// tx.send(7).unwrap();
/// assert_eq!(rx.recv().unwrap(), 7);
/// ```
#[derive(Clone, Debug)]
pub struct RingReceiver<T> {
    shared: Arc<Shared<T>>,
    sender_alive: Weak<SenderAlive>,
    _receiver_alive: Arc<ReceiverAlive>,
}

impl<T> Clone for RingSender<T> {
    fn clone(&self) -> Self {
        self.sender_alive.count.fetch_add(1, Ordering::Relaxed);
        Self {
            shared: Arc::clone(&self.shared),
            receiver_alive: self.receiver_alive.clone(),
            sender_alive: Arc::clone(&self.sender_alive),
        }
    }
}

impl<T> Drop for RingSender<T> {
    fn drop(&mut self) {
        let _ = self.sender_alive.count.fetch_sub(1, Ordering::AcqRel);
    }
}

impl<T> RingSender<T> {
    fn is_receiver_alive(&self) -> bool {
        self.receiver_alive.upgrade().is_some()
    }

    /// Returns the fixed capacity of the ring buffer.
    ///
    /// ```rust
    /// # use crossbeam_ring_channel::ring_bounded;
    /// let (tx, _rx) = ring_bounded::<i32>(3);
    /// assert_eq!(tx.capacity(), 3);
    /// ```
    pub fn capacity(&self) -> usize {
        self.shared.queue.capacity()
    }

    /// Returns the number of buffered items.
    ///
    /// ```rust
    /// # use crossbeam_ring_channel::ring_bounded;
    /// let (tx, _rx) = ring_bounded::<i32>(2);
    /// assert_eq!(tx.len(), 0);
    /// tx.send(1).unwrap();
    /// assert_eq!(tx.len(), 1);
    /// ```
    pub fn len(&self) -> usize {
        self.shared.queue.len()
    }

    /// Returns `true` when the buffer is empty.
    ///
    /// ```rust
    /// # use crossbeam_ring_channel::ring_bounded;
    /// let (tx, _rx) = ring_bounded::<i32>(1);
    /// assert!(tx.is_empty());
    /// tx.send(5).unwrap();
    /// assert!(!tx.is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.shared.queue.is_empty()
    }

    /// Returns `true` when the buffer is at capacity.
    ///
    /// ```rust
    /// # use crossbeam_ring_channel::ring_bounded;
    /// let (tx, _rx) = ring_bounded::<i32>(1);
    /// assert!(!tx.is_full());
    /// tx.send(5).unwrap();
    /// assert!(tx.is_full());
    /// ```
    pub fn is_full(&self) -> bool {
        self.shared.queue.is_full()
    }

    /// Returns `true` if both senders are for the same channel.
    ///
    /// ```rust
    /// # use crossbeam_ring_channel::ring_bounded;
    /// let (tx, _rx) = ring_bounded::<i32>(1);
    /// let tx2 = tx.clone();
    /// assert!(tx.same_channel(&tx2));
    /// ```
    pub fn same_channel(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }

    /// Sends a message without blocking.
    ///
    /// When the buffer is full, the oldest item is dropped.
    ///
    /// ```rust
    /// # use crossbeam_ring_channel::ring_bounded;
    /// let (tx, rx) = ring_bounded::<i32>(1);
    /// tx.send(7).unwrap();
    /// assert_eq!(rx.recv().unwrap(), 7);
    /// ```
    pub fn send(&self, msg: T) -> Result<(), SendError<T>> {
        if !self.is_receiver_alive() {
            return Err(SendError(msg));
        }

        let evicted = self.shared.queue.force_push(msg);
        if evicted.is_none() {
            // Token count tracks available items; this should not block.
            let _ = self.sender_alive.ready_tx.try_send(());
        }

        Ok(())
    }
}

impl<T> RingReceiver<T> {
    pub(crate) fn is_sender_alive(&self) -> bool {
        self.sender_alive.upgrade().is_some()
    }

    /// Returns the fixed capacity of the ring buffer.
    ///
    /// ```rust
    /// # use crossbeam_ring_channel::ring_bounded;
    /// let (_tx, rx) = ring_bounded::<i32>(3);
    /// assert_eq!(rx.capacity(), 3);
    /// ```
    pub fn capacity(&self) -> usize {
        self.shared.queue.capacity()
    }

    /// Returns the number of buffered items.
    ///
    /// ```rust
    /// # use crossbeam_ring_channel::ring_bounded;
    /// let (tx, rx) = ring_bounded::<i32>(2);
    /// assert_eq!(rx.len(), 0);
    /// tx.send(1).unwrap();
    /// assert_eq!(rx.len(), 1);
    /// ```
    pub fn len(&self) -> usize {
        self.shared.queue.len()
    }

    /// Returns `true` when the buffer is empty.
    ///
    /// ```rust
    /// # use crossbeam_ring_channel::ring_bounded;
    /// let (_tx, rx) = ring_bounded::<i32>(1);
    /// assert!(rx.is_empty());
    /// ```
    pub fn is_empty(&self) -> bool {
        self.shared.queue.is_empty()
    }

    /// Returns `true` when the buffer is at capacity.
    ///
    /// ```rust
    /// # use crossbeam_ring_channel::ring_bounded;
    /// let (tx, rx) = ring_bounded::<i32>(1);
    /// tx.send(1).unwrap();
    /// assert!(rx.is_full());
    /// ```
    pub fn is_full(&self) -> bool {
        self.shared.queue.is_full()
    }

    /// Returns `true` if both receivers are for the same channel.
    ///
    /// ```rust
    /// # use crossbeam_ring_channel::ring_bounded;
    /// let (_tx, rx) = ring_bounded::<i32>(1);
    /// let rx2 = rx.clone();
    /// assert!(rx.same_channel(&rx2));
    /// ```
    pub fn same_channel(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }

    /// Blocks until a message is available or all senders are dropped.
    ///
    /// ```rust
    /// # use crossbeam_ring_channel::ring_bounded;
    /// let (tx, rx) = ring_bounded::<i32>(1);
    /// tx.send(9).unwrap();
    /// assert_eq!(rx.recv().unwrap(), 9);
    /// ```
    pub fn recv(&self) -> Result<T, RecvError> {
        loop {
            if !self.is_sender_alive() && self.shared.queue.is_empty() {
                return Err(RecvError);
            }

            match self.shared.ready_rx.recv() {
                Ok(()) => match self.shared.queue.pop() {
                    Some(msg) => return Ok(msg),
                    None => continue,
                },
                Err(_) => match self.shared.queue.pop() {
                    Some(msg) => return Ok(msg),
                    None => return Err(RecvError),
                },
            }
        }
    }

    /// Attempts to receive without blocking.
    ///
    /// ```rust
    /// # use crossbeam_ring_channel::ring_bounded;
    /// let (tx, rx) = ring_bounded::<i32>(1);
    /// tx.send(3).unwrap();
    /// assert_eq!(rx.try_recv().unwrap(), 3);
    /// ```
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        match self.shared.ready_rx.try_recv() {
            Ok(()) => match self.shared.queue.pop() {
                Some(msg) => Ok(msg),
                None => Err(TryRecvError::Empty),
            },
            Err(TryRecvError::Empty) => {
                if !self.is_sender_alive() && self.shared.queue.is_empty() {
                    Err(TryRecvError::Disconnected)
                } else {
                    Err(TryRecvError::Empty)
                }
            }
            Err(TryRecvError::Disconnected) => match self.shared.queue.pop() {
                Some(msg) => Ok(msg),
                None => Err(TryRecvError::Disconnected),
            },
        }
    }

    /// Receives a message, timing out if none becomes available.
    ///
    /// ```rust
    /// # use crossbeam_ring_channel::ring_bounded;
    /// # use std::time::Duration;
    /// let (tx, rx) = ring_bounded::<i32>(1);
    /// tx.send(4).unwrap();
    /// assert_eq!(rx.recv_timeout(Duration::from_secs(1)).unwrap(), 4);
    /// ```
    pub fn recv_timeout(&self, timeout: Duration) -> Result<T, RecvTimeoutError> {
        let deadline = Instant::now() + timeout;
        loop {
            if !self.is_sender_alive() && self.shared.queue.is_empty() {
                return Err(RecvTimeoutError::Disconnected);
            }

            let now = Instant::now();
            if now >= deadline {
                return Err(RecvTimeoutError::Timeout);
            }

            let remaining = deadline - now;
            match self.shared.ready_rx.recv_timeout(remaining) {
                Ok(()) => match self.shared.queue.pop() {
                    Some(msg) => return Ok(msg),
                    None => continue,
                },
                Err(RecvTimeoutError::Timeout) => return Err(RecvTimeoutError::Timeout),
                Err(RecvTimeoutError::Disconnected) => match self.shared.queue.pop() {
                    Some(msg) => return Ok(msg),
                    None => return Err(RecvTimeoutError::Disconnected),
                },
            }
        }
    }

    pub(crate) fn ready_rx(&self) -> &Receiver<()> {
        &self.shared.ready_rx
    }

    pub(crate) fn queue(&self) -> &ArrayQueue<T> {
        &self.shared.queue
    }
}

/// Creates a ring-buffer channel with the given capacity.
///
/// The channel is bounded and never blocks on send; when full, it evicts the
/// oldest item.
///
/// ```rust
/// use crossbeam_ring_channel::ring_bounded;
///
/// let (tx, rx) = ring_bounded(2);
/// tx.send("a").unwrap();
/// tx.send("b").unwrap();
/// tx.send("c").unwrap();
///
/// assert_eq!(rx.recv().unwrap(), "b");
/// assert_eq!(rx.recv().unwrap(), "c");
/// ```
pub fn ring_bounded<T>(size: usize) -> (RingSender<T>, RingReceiver<T>) {
    if size < 1 {
        panic!("ring_bounded channel must be at least size 1");
    }

    let queue = ArrayQueue::new(size);
    let (ready_tx, ready_rx) = bounded(size);

    let shared = Arc::new(Shared {
        queue,
        ready_rx,
    });
    let sender_alive = Arc::new(SenderAlive {
        count: AtomicUsize::new(1),
        ready_tx,
    });
    let receiver_alive = Arc::new(ReceiverAlive);

    (
        RingSender {
            shared: Arc::clone(&shared),
            receiver_alive: Arc::downgrade(&receiver_alive),
            sender_alive: Arc::clone(&sender_alive),
        },
        RingReceiver {
            shared,
            sender_alive: Arc::downgrade(&sender_alive),
            _receiver_alive: receiver_alive,
        },
    )
}

#[cfg(test)]
mod tests {
    use std::{sync::atomic::Ordering, thread, time::Duration};

    use super::*;

    #[test]
    fn capacity_matches_size() {
        let (tx, rx) = ring_bounded::<i32>(3);
        assert_eq!(tx.capacity(), 3);
        assert_eq!(rx.capacity(), 3);
    }

    #[test]
    fn is_empty_true_when_no_items() {
        let (tx, rx) = ring_bounded::<i32>(2);
        assert!(tx.is_empty());
        assert!(rx.is_empty());
    }

    #[test]
    fn is_full_true_at_capacity() {
        let (tx, rx) = ring_bounded::<i32>(2);
        tx.send(1).unwrap();
        tx.send(2).unwrap();
        assert!(tx.is_full());
        assert!(rx.is_full());
    }

    #[test]
    fn len_tracks_items() {
        let (tx, rx) = ring_bounded::<i32>(2);
        assert_eq!(tx.len(), 0);
        tx.send(1).unwrap();
        assert_eq!(tx.len(), 1);
        rx.recv().unwrap();
        assert_eq!(rx.len(), 0);
    }

    #[test]
    fn send_succeeds_with_receiver() {
        let (tx, rx) = ring_bounded::<i32>(1);
        tx.send(7).unwrap();
        assert_eq!(rx.recv().unwrap(), 7);
    }

    #[test]
    fn send_errors_when_no_receivers() {
        let (tx, rx) = ring_bounded::<i32>(1);
        drop(rx);
        assert!(tx.send(1).is_err());
    }

    #[test]
    fn recv_errors_when_no_senders() {
        let (tx, rx) = ring_bounded::<i32>(1);
        drop(tx);
        assert!(rx.recv().is_err());
    }

    #[test]
    fn try_recv_empty_when_no_items() {
        let (_tx, rx) = ring_bounded::<i32>(1);
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    }

    #[test]
    fn try_recv_disconnected_when_no_senders() {
        let (tx, rx) = ring_bounded::<i32>(1);
        drop(tx);
        assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
    }

    #[test]
    fn recv_timeout_times_out() {
        let (_tx, rx) = ring_bounded::<i32>(1);
        assert_eq!(
            rx.recv_timeout(Duration::from_millis(20)),
            Err(RecvTimeoutError::Timeout)
        );
    }

    #[test]
    fn recv_timeout_disconnected_when_no_senders() {
        let (tx, rx) = ring_bounded::<i32>(1);
        drop(tx);
        assert_eq!(
            rx.recv_timeout(Duration::from_millis(20)),
            Err(RecvTimeoutError::Disconnected)
        );
    }

    #[test]
    fn recv_timeout_disconnect_wakes_all_receivers() {
        let (tx, rx) = ring_bounded::<i32>(1);
        let rx2 = rx.clone();

        let handle1 = thread::spawn(move || rx.recv_timeout(Duration::from_millis(50)));
        let handle2 = thread::spawn(move || rx2.recv_timeout(Duration::from_millis(50)));

        thread::sleep(Duration::from_millis(10));
        drop(tx);

        assert_eq!(
            handle1.join().unwrap(),
            Err(RecvTimeoutError::Disconnected)
        );
        assert_eq!(
            handle2.join().unwrap(),
            Err(RecvTimeoutError::Disconnected)
        );
    }

    #[test]
    fn evicts_oldest_on_full() {
        let (tx, rx) = ring_bounded::<i32>(2);
        tx.send(1).unwrap();
        tx.send(2).unwrap();
        tx.send(3).unwrap();
        assert_eq!(rx.recv().unwrap(), 2);
        assert_eq!(rx.recv().unwrap(), 3);
    }

    #[test]
    fn same_channel_true_for_clones() {
        let (tx, _rx) = ring_bounded::<i32>(1);
        let tx2 = tx.clone();
        assert!(tx.same_channel(&tx2));
    }

    #[test]
    fn same_channel_false_for_other() {
        let (tx1, _rx1) = ring_bounded::<i32>(1);
        let (tx2, _rx2) = ring_bounded::<i32>(1);
        assert!(!tx1.same_channel(&tx2));
    }

    #[test]
    fn receiver_same_channel_true_for_clones() {
        let (_tx, rx) = ring_bounded::<i32>(1);
        let rx2 = rx.clone();
        assert!(rx.same_channel(&rx2));
    }

    #[test]
    fn receiver_same_channel_false_for_other() {
        let (_tx1, rx1) = ring_bounded::<i32>(1);
        let (_tx2, rx2) = ring_bounded::<i32>(1);
        assert!(!rx1.same_channel(&rx2));
    }

    #[test]
    fn recv_blocks_until_message() {
        let (tx, rx) = ring_bounded::<i32>(1);

        let handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            tx.send(8).unwrap();
        });

        assert_eq!(rx.recv().unwrap(), 8);
        handle.join().unwrap();
    }

    #[test]
    fn sender_alive_count_tracks_clones() {
        let (tx, _rx) = ring_bounded::<i32>(1);
        assert_eq!(tx.sender_alive.count.load(Ordering::Relaxed), 1);
        let tx2 = tx.clone();
        assert_eq!(tx.sender_alive.count.load(Ordering::Relaxed), 2);
        drop(tx2);
        assert_eq!(tx.sender_alive.count.load(Ordering::Relaxed), 1);
    }

    #[test]
    #[should_panic(expected = "Spurious wakeup on select while senders are alive.")]
    fn select_complete_recv_panics_on_spurious_token() {
        let (_tx, rx) = ring_bounded::<i32>(1);
        let _ = crate::SelectRecvAdapter::complete_recv(&rx, Ok(()));
    }
}
