//! Fan-out from the dispatcher to the gRPC streams.
//!
//! The dispatcher must never wait for a client. Each subscriber has its own bounded queue; when it is
//! full, that subscriber loses the tick (and is told how many it lost) while everyone else is
//! unaffected. The routing table is read without locks: a new or leaving subscriber builds a new
//! table and swaps it in.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard};

use arc_swap::ArcSwap;
use engine::Tick;
use tokio::sync::mpsc;

struct Subscriber {
    id: u64,
    /// Bit `1 << kind` is set for each wanted tick kind.
    kinds: u8,
    tx: mpsc::Sender<Tick>,
    dropped: Arc<AtomicU64>,
}

/// Subscribers of each instrument, indexed by instrument id.
type Routes = Vec<Vec<Arc<Subscriber>>>;

struct Admin {
    next_id: u64,
    active: usize,
    closed: bool,
}

pub struct Hub {
    routes: ArcSwap<Routes>,
    admin: Mutex<Admin>,
    queue: usize,
    max_subscribers: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub enum SubscribeError {
    TooMany,
    ShuttingDown,
}

impl Hub {
    pub fn new(instruments: usize, queue: usize, max_subscribers: usize) -> Arc<Self> {
        Arc::new(Self {
            routes: ArcSwap::from_pointee((0..instruments).map(|_| Vec::new()).collect()),
            admin: Mutex::new(Admin {
                next_id: 0,
                active: 0,
                closed: false,
            }),
            queue: queue.max(1),
            max_subscribers,
        })
    }

    /// Hot path. Returns the number of subscribers that lost this tick.
    pub fn publish(&self, tick: &Tick) -> u64 {
        let mut lost = 0;
        for sub in &self.routes.load()[tick.instrument as usize] {
            if sub.kinds & (1 << tick.kind) == 0 {
                continue;
            }
            if let Err(mpsc::error::TrySendError::Full(_)) = sub.tx.try_send(*tick) {
                sub.dropped.fetch_add(1, Relaxed);
                lost += 1;
            }
        }
        lost
    }

    pub fn subscribe(
        self: &Arc<Self>,
        instruments: &[u32],
        kinds: u8,
    ) -> Result<Subscription, SubscribeError> {
        let mut admin = self.lock();
        if admin.closed {
            return Err(SubscribeError::ShuttingDown);
        }
        if admin.active >= self.max_subscribers {
            return Err(SubscribeError::TooMany);
        }
        admin.active += 1;
        admin.next_id += 1;
        let id = admin.next_id;
        let (tx, rx) = mpsc::channel(self.queue);
        let dropped = Arc::new(AtomicU64::new(0));
        let sub = Arc::new(Subscriber {
            id,
            kinds,
            tx,
            dropped: dropped.clone(),
        });
        let mut routes = Routes::clone(&self.routes.load());
        for &i in instruments {
            routes[i as usize].push(sub.clone());
        }
        self.routes.store(Arc::new(routes));
        Ok(Subscription {
            hub: self.clone(),
            id,
            rx,
            dropped,
        })
    }

    pub fn subscribers(&self) -> usize {
        self.lock().active
    }

    /// Ends every stream after its queued ticks, and refuses new ones.
    pub fn close(&self) {
        let mut admin = self.lock();
        admin.closed = true;
        let empty = self.routes.load().iter().map(|_| Vec::new()).collect();
        self.routes.store(Arc::new(empty));
    }

    fn remove(&self, id: u64) {
        let mut admin = self.lock();
        admin.active -= 1;
        let mut routes = Routes::clone(&self.routes.load());
        for subs in &mut routes {
            subs.retain(|s| s.id != id);
        }
        self.routes.store(Arc::new(routes));
    }

    fn lock(&self) -> MutexGuard<'_, Admin> {
        self.admin.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// One client's queue. Dropping it unsubscribes.
pub struct Subscription {
    hub: Arc<Hub>,
    id: u64,
    rx: mpsc::Receiver<Tick>,
    dropped: Arc<AtomicU64>,
}

impl Subscription {
    /// Waits for at least one tick, then takes everything queued, up to `max`. 0 means closed.
    pub async fn recv_many(&mut self, buf: &mut Vec<Tick>, max: usize) -> usize {
        self.rx.recv_many(buf, max).await
    }
    /// Ticks lost since the last call.
    pub fn take_dropped(&self) -> u64 {
        self.dropped.swap(0, Relaxed)
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.hub.remove(self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use engine::{KIND_QUOTE, KIND_TRADE};

    fn tick(instrument: u32, kind: u8, seq: u64) -> Tick {
        Tick {
            instrument,
            kind,
            seq,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn a_slow_subscriber_loses_ticks_alone_and_is_told() {
        let hub = Hub::new(1, 2, 10);
        let mut slow = hub.subscribe(&[0], 0xff).unwrap();
        let mut fast = hub.subscribe(&[0], 0xff).unwrap();
        let (mut got_fast, mut got_slow) = (Vec::new(), Vec::new());
        for seq in 1..=5 {
            hub.publish(&tick(0, KIND_QUOTE, seq));
            fast.recv_many(&mut got_fast, 10).await;
        }
        slow.recv_many(&mut got_slow, 10).await;
        assert_eq!(got_fast.len(), 5);
        assert_eq!(got_slow.iter().map(|t| t.seq).collect::<Vec<_>>(), [1, 2]);
        assert_eq!(
            (slow.take_dropped(), slow.take_dropped(), fast.take_dropped()),
            (3, 0, 0)
        );
    }

    #[tokio::test]
    async fn filters_limits_and_close() {
        let hub = Hub::new(2, 8, 1);
        let mut sub = hub.subscribe(&[1], 1 << KIND_TRADE).unwrap();
        assert_eq!(hub.subscribe(&[0], 0xff).err(), Some(SubscribeError::TooMany));
        hub.publish(&tick(0, KIND_TRADE, 1)); // other instrument
        hub.publish(&tick(1, KIND_QUOTE, 2)); // other kind
        hub.publish(&tick(1, KIND_TRADE, 3));
        hub.close();
        let mut got = Vec::new();
        assert_eq!(sub.recv_many(&mut got, 10).await, 1);
        assert_eq!(got[0].seq, 3);
        assert_eq!(sub.recv_many(&mut got, 10).await, 0); // closed
        drop(sub);
        assert_eq!(hub.subscribers(), 0);
        assert_eq!(
            hub.subscribe(&[0], 0xff).err(),
            Some(SubscribeError::ShuttingDown)
        );
    }
}
