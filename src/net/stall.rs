//! When a peer with a busy queue stops to count for the room of a topic.
//!
//! The writer has 2 limits of its own for a peer that takes nothing: it closes the connection
//! after a write without progress for [`WRITE_TIMEOUT`] (60 s), and after a wait for a stream
//! for [`OPEN_TIMEOUT`] (15 s). This rule comes first and closes nothing: it only stops a sender
//! from waiting for that peer.
//!
//! [`WRITE_TIMEOUT`]: super::wire::WRITE_TIMEOUT
//! [`OPEN_TIMEOUT`]: super::wire::OPEN_TIMEOUT

use std::time::Duration;

use n0_future::time::Instant;

/// The time in which a busy queue must pass [`STALL_MIN_BYTES`].
pub(super) const STALL_AFTER: Duration = Duration::from_secs(10);

/// The bytes that must leave a busy queue in each [`STALL_AFTER`], about 200 kbit/s.
pub(super) const STALL_MIN_BYTES: usize = 256 * 1024;

/// What we saw of the queue to one peer since it got busy.
#[derive(Debug, Default)]
pub(super) struct Stall {
    /// The start of the window now, and the bytes that had left the queue by then.
    window: Option<(Instant, usize)>,
    stalled: bool,
}

impl Stall {
    /// Returns what the last [`Self::observe`] returned.
    pub(super) fn is_stalled(&self) -> bool {
        self.stalled
    }

    /// Returns whether the peer is stalled, from a queue that is `busy` and that `left` bytes
    /// have left.
    ///
    /// This is the whole rule. A queue that is not busy starts over. A busy one is stalled when
    /// less than [`STALL_MIN_BYTES`] leave it in a window of [`STALL_AFTER`], and stays so until
    /// it is not busy. The windows follow each other, so a peer that stops is found within 2.
    pub(super) fn observe(&mut self, now: Instant, busy: bool, left: usize) -> bool {
        if !busy {
            *self = Self::default();
            return false;
        }
        let (since, base) = *self.window.get_or_insert((now, left));
        if !self.stalled && now.duration_since(since) >= STALL_AFTER {
            if left.wrapping_sub(base) < STALL_MIN_BYTES {
                self.stalled = true;
            } else {
                self.window = Some((now, left));
            }
        }
        self.stalled
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_busy_queue_that_gives_too_little_is_stalled_until_it_is_not_busy() {
        let start = Instant::now();
        let mut stall = Stall::default();
        assert!(!stall.observe(start, true, 0));
        let early = start + STALL_AFTER - Duration::from_millis(1);
        assert!(!stall.observe(early, true, 0), "before the limit");
        let late = start + STALL_AFTER;
        assert!(stall.observe(late, true, STALL_MIN_BYTES - 1));
        assert!(
            stall.observe(late, true, 2 * STALL_MIN_BYTES),
            "bytes alone do not end a stall"
        );
        assert!(!stall.observe(late, false, 2 * STALL_MIN_BYTES));
        assert!(
            !stall.observe(late, true, 2 * STALL_MIN_BYTES),
            "starts over"
        );
    }

    #[test]
    fn a_slow_queue_that_gives_enough_is_not_stalled() {
        let start = Instant::now();
        let mut stall = Stall::default();
        // The count of left bytes wraps.
        let mut left = usize::MAX - STALL_MIN_BYTES;
        for window in 0..5 {
            let now = start + STALL_AFTER * window;
            assert!(!stall.observe(now, true, left), "window {window}");
            left = left.wrapping_add(STALL_MIN_BYTES);
        }
        // Then it stops: the next full window finds it.
        let stopped = start + STALL_AFTER * 5;
        assert!(!stall.observe(stopped, true, left));
        assert!(stall.observe(stopped + STALL_AFTER, true, left));
    }
}
