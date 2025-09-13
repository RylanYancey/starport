
//! Wrappers to make it easy to swap out and test implementations.

use std::sync::Arc;

pub type TryRecvError = crossbeam_channel::TryRecvError;
pub type RecvError = crossbeam_channel::RecvError;
pub type TrySendError<T> = crossbeam_channel::TrySendError<T>;
pub type SendError<T> = crossbeam_channel::SendError<T>;

pub fn channel<T>(capacity: usize) -> (Tx<T>, Rx<T>) {
    let (tx, rx) = crossbeam_channel::bounded(capacity);
    (Tx { tx }, Rx { rx })
}

#[derive(Clone)]
pub struct Tx<T> {
    tx: crossbeam_channel::Sender<T>,
}

impl<T> Tx<T> {
    pub fn send(&self, msg: T) -> Result<(), SendError<T>> {
        self.tx.send(msg)
    }

    pub fn try_send(&self, msg: T) -> Result<(), TrySendError<T>> {
        self.tx.try_send(msg)
    }

    pub fn is_full(&self) -> bool {
        self.tx.is_full()
    }
}

pub struct Rx<T> {
    rx: crossbeam_channel::Receiver<T>,
}

impl<T> Rx<T> {
    pub fn recv(&self) -> Option<T> {
        self.rx.recv().ok()
    }

    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        self.rx.try_recv()
    }

    pub fn is_empty(&self) -> bool {
        self.rx.is_empty()
    }
}

#[derive(Clone)]
pub struct AtomicQueue<T> {
    inner: Arc<crossbeam_queue::ArrayQueue<T>>
}

impl<T> AtomicQueue<T> {
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Arc::new(crossbeam_queue::ArrayQueue::new(capacity))
        }
    }

    pub fn capacity(&self) -> usize {
        self.inner.capacity()
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub fn is_full(&self) -> bool {
        self.inner.is_full()
    }

    /// Overwrites the oldest element if the queue is full.
    pub fn force_push(&self, data: T) -> Option<T> {
        self.inner.force_push(data)
    }

    /// Fails if the queue is full.
    pub fn try_push(&self, data: T) -> Result<(), T> {
        self.inner.push(data)
    }

    pub fn pop(&self) -> Option<T> {
        self.inner.pop()
    }

    pub fn iter(&self) -> AtomicQueueIter<T> {
        AtomicQueueIter {
            queue: AtomicQueue { inner: self.inner.clone() },
            limit: self.len(),
            count: 0,
        }
    }
}

pub struct AtomicQueueIter<T> {
    queue: AtomicQueue<T>,
    limit: usize,
    count: usize,
}

impl<T> Iterator for AtomicQueueIter<T> {
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        if self.limit == self.count {
            None
        } else {
            self.count += 1;
            self.queue.pop()
        }
    }
}