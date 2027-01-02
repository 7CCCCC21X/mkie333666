//! Requests to the BSC nodes that can wait.
//!
//! A node that limits the requests counts all of them, whatever they are for. The scan of
//! the chain asks for most, and used to ask again as soon as it could. Under a limit hardly
//! any was left for the rest: the wallet check without which nothing is bought kept failing.
//! So once a request finds no node that takes it, what can wait goes one at a time, as far
//! apart as the nodes seem to allow. What cannot wait is not held up: the result of an order,
//! and the block of a fill that has just come in.

use std::{
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::time::{Instant, sleep_until};

/// The gap between two requests after the first that no node took.
const LEAST: Duration = Duration::from_millis(200);
/// The longest gap.
const MOST: Duration = Duration::from_millis(1000);
/// A gap that has become shorter than this ends.
const OVER: Duration = Duration::from_millis(50);
/// How long the gap stays before it grows again. What is refused until then may have been on
/// its way before the gap grew.
const SETTLES: Duration = Duration::from_secs(2);
/// How soon a request looks again when one that comes first has not gone yet.
const LOOK: Duration = Duration::from_millis(10);

/// Who goes first when more than one waits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Place {
    /// The check of the wallet: nothing is bought when it is too old.
    First,
    /// Everything else that can wait.
    After,
}

/// How far apart the requests go.
struct Pace {
    /// Zero while the nodes take what they are asked.
    gap: Duration,
    /// The next request goes no earlier.
    next: Instant,
    /// What the queue had counted when the last one went: see `Queue`.
    limits: u64,
    refused: u64,
    /// When the gap last grew.
    grew: Instant,
}
impl Pace {
    fn new(now: Instant) -> Self {
        Self {
            gap: Duration::ZERO,
            next: now,
            limits: 0,
            refused: 0,
            grew: now,
        }
    }
    /// A request goes at `now`. When one has run into a new limit since the last, the gap
    /// grows by half. When requests have only run into a limit that was known, it stays: they
    /// were not sent, and say nothing about how often the nodes can be asked. Otherwise it
    /// gets a little shorter with each request, until it ends.
    fn goes(&mut self, limits: u64, refused: u64, now: Instant) {
        if limits != self.limits {
            if self.gap.is_zero() || now.duration_since(self.grew) >= SETTLES {
                self.gap = (self.gap * 3 / 2).clamp(LEAST, MOST);
                self.grew = now;
            }
        } else if refused == self.refused {
            self.gap = self.gap * 199 / 200;
            if self.gap < OVER {
                self.gap = Duration::ZERO;
            }
        }
        (self.limits, self.refused) = (limits, refused);
        self.next = now + self.gap;
    }
}

/// See the module.
pub(super) struct Queue {
    pace: Mutex<Pace>,
    /// Those of the same place go in the order they came: one looks for its turn, and the
    /// others wait for it here.
    first: tokio::sync::Mutex<()>,
    after: tokio::sync::Mutex<()>,
    /// How many wait in the first place.
    waiting: AtomicUsize,
    /// How many limits the nodes had told of when one last stood in the way of a request.
    limits: AtomicU64,
    /// How many requests no node took because of how often they are asked, whether or not
    /// they were made to wait here.
    refused: AtomicU64,
}
impl Default for Queue {
    fn default() -> Self {
        Self {
            pace: Mutex::new(Pace::new(Instant::now())),
            first: Default::default(),
            after: Default::default(),
            waiting: AtomicUsize::new(0),
            limits: AtomicU64::new(0),
            refused: AtomicU64::new(0),
        }
    }
}
/// One that waits in the first place, until it has gone or was given up.
struct Waits<'a>(&'a AtomicUsize);
impl<'a> Waits<'a> {
    fn new(waiting: &'a AtomicUsize) -> Self {
        waiting.fetch_add(1, Ordering::Relaxed);
        Self(waiting)
    }
}
impl Drop for Waits<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
impl Queue {
    /// No node took a request, and at least one because it is asked too often. The nodes have
    /// told of `limits` limits by now. One can stand in the way of many requests: that makes
    /// it no more than one.
    pub(super) fn refused(&self, limits: u64) {
        self.limits.fetch_max(limits, Ordering::Relaxed);
        self.refused.fetch_add(1, Ordering::Relaxed);
    }
    #[cfg(test)]
    pub(super) fn gap(&self) -> Duration {
        self.pace.lock().unwrap().gap
    }
    /// Whether the requests that can wait are held apart now, as they are for a while after
    /// the nodes have limited them.
    #[cfg(feature = "exchange")]
    pub(super) fn held(&self) -> bool {
        let pace = self.pace.lock().unwrap_or_else(PoisonError::into_inner);
        !pace.gap.is_zero()
    }
    /// Waits until a request may go.
    pub(super) async fn turn(&self, place: Place) {
        let first = place == Place::First;
        let _waits = first.then(|| Waits::new(&self.waiting));
        let line = if first { &self.first } else { &self.after };
        let _line = line.lock().await;
        loop {
            let look = {
                let mut pace = self.pace.lock().unwrap_or_else(PoisonError::into_inner);
                let now = Instant::now();
                let mine = first || pace.gap.is_zero() || self.waiting.load(Ordering::Relaxed) == 0;
                if now < pace.next {
                    pace.next
                } else if mine {
                    let count = |of: &AtomicU64| of.load(Ordering::Relaxed);
                    pace.goes(count(&self.limits), count(&self.refused), now);
                    return;
                } else {
                    now + LOOK
                }
            };
            sleep_until(look).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tokio::time::{sleep, timeout};

    #[test]
    fn the_gap_grows_with_what_is_refused_and_ends_when_nothing_is() {
        let start = Instant::now();
        let mut pace = Pace::new(start);
        let ms = |n: u64| start + Duration::from_millis(n);
        // While the nodes take everything, there is no gap.
        pace.goes(0, 0, ms(0));
        assert_eq!((pace.gap, pace.next), (Duration::ZERO, ms(0)));
        // The first limit starts it.
        pace.goes(1, 1, ms(10));
        assert_eq!((pace.gap, pace.next), (LEAST, ms(210)));
        // What is refused right after may have left before that.
        pace.goes(5, 5, ms(300));
        assert_eq!(pace.gap, LEAST);
        // However many run into that limit, and however long it lasts, the gap stays.
        for refused in 6..40 {
            pace.goes(5, refused, ms(1000 * refused));
            assert_eq!(pace.gap, LEAST, "{refused}");
        }
        // With each new limit it grows by half, up to the most.
        let mut gaps = vec![];
        for limits in 6..12 {
            pace.goes(limits, 40, ms(40_000 + 2000 * limits));
            gaps.push(pace.gap.as_millis());
        }
        assert_eq!(gaps, [300, 450, 675, 1000, 1000, 1000]);
        // Without a refusal it gets shorter, a little each time, and ends.
        let (mut last, mut requests) = (pace.gap, 0);
        while !pace.gap.is_zero() {
            pace.goes(11, 40, ms(20_000));
            assert!(pace.gap < last && pace.next == ms(20_000) + pace.gap);
            assert!(pace.gap.is_zero() || pace.gap >= OVER);
            (last, requests) = (pace.gap, requests + 1);
        }
        assert!((500..700).contains(&requests), "{requests}");
    }

    #[tokio::test]
    async fn nothing_waits_while_the_nodes_take_everything() {
        let queue = Queue::default();
        let all = async {
            for _ in 0..500 {
                queue.turn(Place::After).await;
                queue.turn(Place::First).await;
            }
        };
        timeout(Duration::from_secs(1), all).await.unwrap();
        assert!(queue.gap().is_zero());
    }

    /// Four requests wait, and the one of the wallet check came last. It goes first, and the
    /// others in the order they came, all of them apart.
    #[tokio::test]
    async fn after_a_refusal_requests_go_apart_and_the_wallet_check_goes_first() {
        let queue = Arc::new(Queue::default());
        queue.refused(1);
        // The first one finds out, and does not wait itself.
        queue.turn(Place::After).await;
        let began = Instant::now();
        assert_eq!(queue.gap(), LEAST);
        let gone = Arc::new(Mutex::new(vec![]));
        let mut waiting = vec![];
        for name in ["scan", "shares", "gas", "wallet"] {
            let (queue, gone) = (queue.clone(), gone.clone());
            waiting.push(tokio::spawn(async move {
                let first = name == "wallet";
                let place = if first { Place::First } else { Place::After };
                queue.turn(place).await;
                gone.lock().unwrap().push((name, began.elapsed()));
            }));
            sleep(Duration::from_millis(5)).await;
        }
        for one in waiting {
            one.await.unwrap();
        }
        let gone = gone.lock().unwrap().clone();
        let names = gone.iter().map(|(name, _)| *name).collect::<Vec<_>>();
        assert_eq!(names, ["wallet", "scan", "shares", "gas"]);
        let mut before = Duration::ZERO;
        for (name, at) in gone {
            assert!(at - before >= Duration::from_millis(180), "{name}: {at:?}");
            before = at;
        }
    }

    /// A check that ends while it waits, such as one of a wallet stream that broke off,
    /// leaves its place to the others.
    #[tokio::test]
    async fn one_that_gave_up_holds_nobody_up() {
        let queue = Queue::default();
        queue.refused(1);
        queue.turn(Place::After).await;
        for place in [Place::First, Place::After] {
            let soon = timeout(Duration::from_millis(20), queue.turn(place)).await;
            assert!(soon.is_err());
        }
        let next = timeout(Duration::from_millis(500), queue.turn(Place::After));
        next.await.unwrap();
    }
}
