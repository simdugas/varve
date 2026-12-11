use std::cell::{Cell, Ref, RefCell, RefMut};
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

#[derive(Debug, Default)]
pub(crate) struct Notify {
    generation: Cell<u64>,
    waiters: RefCell<Vec<Waker>>,
}

impl Notify {
    pub(crate) fn notify(&self) {
        self.generation.set(self.generation.get() + 1);
        let mut woken = self.waiters.take();
        for w in woken.drain(..) {
            w.wake();
        }
        let mut waiters = self.waiters.borrow_mut();
        if waiters.is_empty() {
            *waiters = woken;
        }
    }

    pub(crate) fn wait(&self) -> impl Future<Output = ()> + '_ {
        self.wait_since(self.generation())
    }

    pub(crate) fn generation(&self) -> u64 {
        self.generation.get()
    }

    pub(crate) fn wait_since(&self, start: u64) -> impl Future<Output = ()> + '_ {
        poll_fn(move |cx| {
            if self.generation.get() != start {
                return Poll::Ready(());
            }
            let mut waiters = self.waiters.borrow_mut();
            if !waiters.iter().any(|w| w.will_wake(cx.waker())) {
                waiters.push(cx.waker().clone());
            }
            Poll::Pending
        })
    }
}

#[derive(Debug)]
pub(crate) struct RwLock<T> {
    value: RefCell<T>,
    readers: Cell<usize>,
    writer: Cell<bool>,
    queue: RefCell<VecDeque<(u64, bool, Option<Waker>)>>,
    next_ticket: Cell<u64>,
}

pub(crate) struct ReadGuard<'a, T> {
    lock: &'a RwLock<T>,
    value: Ref<'a, T>,
}

pub(crate) struct WriteGuard<'a, T> {
    lock: &'a RwLock<T>,
    value: RefMut<'a, T>,
}

impl<T> RwLock<T> {
    pub(crate) fn new(value: T) -> Self {
        RwLock {
            value: RefCell::new(value),
            readers: Cell::new(0),
            writer: Cell::new(false),
            queue: RefCell::new(VecDeque::new()),
            next_ticket: Cell::new(0),
        }
    }

    pub(crate) async fn read(&self) -> ReadGuard<'_, T> {
        self.acquire(false).await;
        ReadGuard {
            lock: self,
            value: self.value.borrow(),
        }
    }

    pub(crate) async fn write(&self) -> WriteGuard<'_, T> {
        self.acquire(true).await;
        WriteGuard {
            lock: self,
            value: self.value.borrow_mut(),
        }
    }

    fn can_take(&self, write: bool) -> bool {
        if write {
            !self.writer.get() && self.readers.get() == 0
        } else {
            !self.writer.get()
        }
    }

    fn take(&self, write: bool) {
        if write {
            self.writer.set(true);
        } else {
            self.readers.set(self.readers.get() + 1);
        }
    }

    async fn acquire(&self, write: bool) {
        if self.queue.borrow().is_empty() && self.can_take(write) {
            self.take(write);
            return;
        }
        let ticket = self.next_ticket.get();
        self.next_ticket.set(ticket + 1);
        self.queue.borrow_mut().push_back((ticket, write, None));
        let mut waiting = Waiting {
            lock: self,
            ticket,
            done: false,
        };
        poll_fn(|cx| {
            let mut queue = self.queue.borrow_mut();
            let front = queue.front().map(|e| e.0);
            if front == Some(ticket) && self.can_take(write) {
                queue.pop_front();
                drop(queue);
                self.take(write);
                waiting.done = true;
                self.wake_front();
                return Poll::Ready(());
            }
            if let Some(e) = queue.iter_mut().find(|e| e.0 == ticket) {
                e.2 = Some(cx.waker().clone());
            }
            Poll::Pending
        })
        .await;
    }

    fn wake_front(&self) {
        let queue = self.queue.borrow();
        if let Some((_, write, Some(w))) = queue.front()
            && self.can_take(*write)
        {
            w.wake_by_ref();
        }
    }
}

struct Waiting<'a, T> {
    lock: &'a RwLock<T>,
    ticket: u64,
    done: bool,
}

impl<T> Drop for Waiting<'_, T> {
    fn drop(&mut self) {
        if !self.done {
            self.lock.queue.borrow_mut().retain(|e| e.0 != self.ticket);
            self.lock.wake_front();
        }
    }
}

impl<T> std::ops::Deref for ReadGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T> std::ops::Deref for WriteGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T> std::ops::DerefMut for WriteGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.value
    }
}

impl<T> Drop for ReadGuard<'_, T> {
    fn drop(&mut self) {
        self.lock.readers.set(self.lock.readers.get() - 1);
        self.lock.wake_front();
    }
}

impl<T> Drop for WriteGuard<'_, T> {
    fn drop(&mut self) {
        self.lock.writer.set(false);
        self.lock.wake_front();
    }
}

pub(crate) enum Either<A, B> {
    Left(A),
    Right(B),
}

pub(crate) struct CancelSafe<F>(pub(crate) F);

pub(crate) async fn race<A: Future, B: Future>(
    a: CancelSafe<A>,
    b: CancelSafe<B>,
) -> Either<A::Output, B::Output> {
    let mut a = pin!(a.0);
    let mut b = pin!(b.0);
    poll_fn(|cx| {
        if let Poll::Ready(v) = a.as_mut().poll(cx) {
            return Poll::Ready(Either::Left(v));
        }
        if let Poll::Ready(v) = b.as_mut().poll(cx) {
            return Poll::Ready(Either::Right(v));
        }
        Poll::Pending
    })
    .await
}

pub(crate) async fn sleep_until(deadline: Instant) {
    let now = Instant::now();
    if deadline > now {
        monoio::time::sleep(deadline - now).await;
    }
}

#[derive(Debug, Default)]
pub(crate) struct Counter {
    count: Cell<usize>,
    zero: Notify,
}

pub(crate) struct CounterGuard(Rc<Counter>);

impl Counter {
    pub(crate) fn enter(self: &Rc<Self>) -> CounterGuard {
        self.count.set(self.count.get() + 1);
        CounterGuard(self.clone())
    }

    pub(crate) fn get(&self) -> usize {
        self.count.get()
    }

    pub(crate) async fn wait_zero(&self) {
        while self.count.get() != 0 {
            self.zero.wait().await;
        }
    }
}

impl Drop for CounterGuard {
    fn drop(&mut self) {
        let c = &self.0;
        c.count.set(c.count.get() - 1);
        if c.count.get() == 0 {
            c.zero.notify();
        }
    }
}

pub(crate) fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64)
}

pub(crate) fn micros(d: Duration) -> u64 {
    d.as_micros().min(u128::from(u64::MAX)) as u64
}

const BUFFERS_KEEP_BYTES: usize = 32 << 20;

#[derive(Debug, Default)]
pub(crate) struct Buffers {
    free: RefCell<Vec<Vec<u8>>>,
    idle: Cell<usize>,
}

impl Buffers {
    pub(crate) fn take(&self) -> Vec<u8> {
        match self.free.borrow_mut().pop() {
            Some(b) => {
                self.idle.set(self.idle.get() - b.capacity());
                b
            }
            None => Vec::new(),
        }
    }

    pub(crate) fn put(&self, mut b: Vec<u8>) {
        let cap = b.capacity();
        if cap == 0 || self.idle.get() + cap > BUFFERS_KEEP_BYTES {
            return;
        }
        b.clear();
        self.idle.set(self.idle.get() + cap);
        self.free.borrow_mut().push(b);
    }
}
