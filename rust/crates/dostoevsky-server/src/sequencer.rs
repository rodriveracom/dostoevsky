//! The pending-write queue from `wireserver/sequencer.go` (row 11).

use std::collections::VecDeque;
use std::sync::{Condvar, Mutex};

const MAX_GROUP: usize = 64;
const MAX_GROUP_BYTES: usize = 1 << 20;

/// A store write awaiting the sequencer. Publish size is the reserved frame size.
#[derive(Debug, PartialEq, Eq)]
pub enum Write<T> {
    Publish { request: T, size: usize },
    Commit(T),
}

struct State<T> {
    pending: VecDeque<Write<T>>,
    closed: bool,
}

/// A FIFO queue for one writer and any number of connection threads.
///
/// The writer calls `take` until it returns `None`. The server shuts down the
/// producers, closes the queue, then joins the writer after it drains the queue.
pub struct WriteQueue<T> {
    state: Mutex<State<T>>,
    more: Condvar,
}

impl<T> Default for WriteQueue<T> {
    fn default() -> Self {
        Self {
            state: Mutex::new(State {
                pending: VecDeque::new(),
                closed: false,
            }),
            more: Condvar::new(),
        }
    }
}

impl<T> WriteQueue<T> {
    /// Returns ownership of a write if the queue has already closed.
    pub fn add(&self, write: Write<T>) -> Result<(), Write<T>> {
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return Err(write);
        }

        state.pending.push_back(write);
        self.more.notify_one();
        Ok(())
    }

    /// Takes the first commit or the bounded run of publishes at the front.
    pub fn take(&self) -> Option<Vec<Write<T>>> {
        let state = self.state.lock().unwrap();
        let mut state = self
            .more
            .wait_while(state, |state| state.pending.is_empty() && !state.closed)
            .unwrap();

        let count = match state.pending.front()? {
            Write::Publish { size, .. } => publish_group_len(&state.pending, *size),
            Write::Commit(_) => 1,
        };
        Some(state.pending.drain(..count).collect())
    }

    /// Wakes the writer so it can finish queued writes and exit.
    pub fn close(&self) {
        self.state.lock().unwrap().closed = true;
        self.more.notify_one();
    }
}

fn publish_group_len<T>(pending: &VecDeque<Write<T>>, first_size: usize) -> usize {
    let Some(mut remaining) = MAX_GROUP_BYTES.checked_sub(first_size) else {
        return 1;
    };

    let mut count = 1;
    for write in pending.iter().skip(1).take(MAX_GROUP - 1) {
        let Write::Publish { size, .. } = write else {
            break;
        };
        let Some(next_remaining) = remaining.checked_sub(*size) else {
            break;
        };
        remaining = next_remaining;
        count += 1;
    }
    count
}

#[cfg(test)]
mod tests {
    use super::*;

    fn publish(request: usize, size: usize) -> Write<usize> {
        Write::Publish { request, size }
    }

    #[test]
    fn commits_split_publish_groups_and_close_drains_the_queue() {
        let queue = WriteQueue::default();
        let first = [publish(0, 1), publish(1, 2)];
        queue.add(publish(0, 1)).unwrap();
        queue.add(publish(1, 2)).unwrap();
        queue.add(Write::Commit(2)).unwrap();
        queue.add(publish(3, 1)).unwrap();
        queue.close();

        assert_eq!(queue.take().unwrap(), first);
        assert_eq!(queue.take().unwrap(), [Write::Commit(2)]);
        assert_eq!(queue.take().unwrap(), [publish(3, 1)]);
        assert_eq!(queue.take(), None);
        assert_eq!(queue.add(Write::Commit(4)), Err(Write::Commit(4)));
    }

    #[test]
    fn a_group_may_equal_the_byte_limit_and_an_oversize_publish_goes_alone() {
        let queue = WriteQueue::default();
        queue.add(publish(0, MAX_GROUP_BYTES - 1)).unwrap();
        queue.add(publish(1, 1)).unwrap();
        queue.add(publish(2, MAX_GROUP_BYTES + 1)).unwrap();
        queue.add(publish(3, 1)).unwrap();
        queue.close();

        assert_eq!(queue.take().unwrap(), [publish(0, MAX_GROUP_BYTES - 1), publish(1, 1)]);
        assert_eq!(queue.take().unwrap(), [publish(2, MAX_GROUP_BYTES + 1)]);
        assert_eq!(queue.take().unwrap(), [publish(3, 1)]);
    }

    #[test]
    fn groups_hold_at_most_sixty_four_publishes() {
        let queue = WriteQueue::default();
        for request in 0..=MAX_GROUP {
            queue.add(publish(request, 1)).unwrap();
        }
        queue.close();

        assert_eq!(
            queue.take().unwrap(),
            (0..MAX_GROUP).map(|request| publish(request, 1)).collect::<Vec<_>>()
        );
        assert_eq!(queue.take().unwrap(), [publish(MAX_GROUP, 1)]);
    }
}
