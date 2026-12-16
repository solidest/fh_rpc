//! Per-stream and connection-level credit flow control arithmetic (DESIGN 6.9.2).

/// Flow-control error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlowError {
    /// Peer sent more bytes than the advertised receive window allows.
    WindowExceeded,
}

/// Sender-side credit ledger for one logical stream.
///
/// Tracks both the stream send credit and the shared connection send credit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SendCredit {
    stream: u32,
    conn: u32,
}

impl SendCredit {
    pub fn new(stream_window: u32, conn_window: u32) -> Self {
        SendCredit {
            stream: stream_window,
            conn: conn_window,
        }
    }

    pub fn stream_available(&self) -> u32 {
        self.stream
    }

    pub fn conn_available(&self) -> u32 {
        self.conn
    }

    /// Maximum number of bytes that can be sent now, bounded by `want` and
    /// the configured per-frame payload cap. Returns 0 when blocked.
    pub fn chunk_size(&self, want: usize, max_payload: usize) -> usize {
        let cap = want.min(max_payload);
        let avail = self.stream.min(self.conn) as usize;
        cap.min(avail)
    }

    /// Deduct `n` bytes from both ledgers; returns false if insufficient.
    pub fn try_consume(&mut self, n: u32) -> bool {
        if self.stream < n || self.conn < n {
            return false;
        }
        self.stream -= n;
        self.conn -= n;
        true
    }

    /// Apply a stream-level `WINDOW_UPDATE`, saturating at `u32::MAX`.
    pub fn grant_stream(&mut self, increment: u32) -> bool {
        let (v, overflow) = self.stream.overflowing_add(increment);
        if overflow {
            self.stream = u32::MAX;
            true
        } else {
            self.stream = v;
            false
        }
    }

    /// Apply a connection-level `WINDOW_UPDATE`, saturating at `u32::MAX`.
    pub fn grant_conn(&mut self, increment: u32) -> bool {
        let (v, overflow) = self.conn.overflowing_add(increment);
        if overflow {
            self.conn = u32::MAX;
            true
        } else {
            self.conn = v;
            false
        }
    }

    /// Drop stream credit accounting when a stream terminates.
    ///
    /// Connection credit is not refunded here: it is restored by the peer's
    /// `WINDOW_UPDATE(0)` when the stream's buffered bytes are discarded.
    pub fn clear_stream(&mut self) {
        self.stream = 0;
    }
}

/// Receiver-side window accounting for one stream.
///
/// The receive buffer is hard-bounded by the advertised window. Consumed
/// bytes accumulate until they reach the half-window threshold, at which
/// point a `WINDOW_UPDATE` increment is emitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecvWindow {
    limit: u32,
    available: u32,
    buffered: u32,
    consumed_since_update: u32,
    threshold: u32,
}

impl RecvWindow {
    pub fn new(limit: u32) -> Self {
        let threshold = (limit / 2).max(1);
        RecvWindow {
            limit,
            available: limit,
            buffered: 0,
            consumed_since_update: 0,
            threshold,
        }
    }

    pub fn limit(&self) -> u32 {
        self.limit
    }

    pub fn available(&self) -> u32 {
        self.available
    }

    pub fn buffered(&self) -> u32 {
        self.buffered
    }

    pub fn consumed_pending(&self) -> u32 {
        self.consumed_since_update
    }

    /// Account for `n` received bytes; fails if they exceed the window.
    pub fn on_data(&mut self, n: u32) -> Result<(), FlowError> {
        if n > self.available {
            return Err(FlowError::WindowExceeded);
        }
        self.available -= n;
        self.buffered = self.buffered.saturating_add(n);
        Ok(())
    }

    /// Account for `n` bytes consumed by the application. The advertised
    /// window is restored when the resulting `WINDOW_UPDATE` is emitted.
    pub fn on_consumed(&mut self, n: u32) {
        self.buffered = self.buffered.saturating_sub(n);
        self.consumed_since_update = self.consumed_since_update.saturating_add(n);
    }

    /// Return the pending `WINDOW_UPDATE` increment once the half-window
    /// threshold is reached (or when `force` is set and bytes are pending),
    /// restoring the advertised window by the emitted increment.
    pub fn take_update(&mut self, force: bool) -> Option<u32> {
        if self.consumed_since_update == 0 {
            return None;
        }
        if force || self.consumed_since_update >= self.threshold {
            let inc = self.consumed_since_update;
            self.consumed_since_update = 0;
            self.available = self.available.saturating_add(inc).min(self.limit);
            Some(inc)
        } else {
            None
        }
    }

    /// Return all unconsumed bytes when the stream is discarded/reset.
    ///
    /// For reset streams only connection-level credit is returned; stream-level
    /// credit accounting is retired. Returns `(unconsumed_buffered_bytes,
    /// pending_consumed_bytes)`.
    pub fn discard(&mut self) -> (u32, u32) {
        let buffered = self.buffered;
        let pending = self.consumed_since_update;
        self.available = self.limit;
        self.buffered = 0;
        self.consumed_since_update = 0;
        (buffered, pending)
    }
}

/// Number of bytes of connection credit to return for a late `STREAM_DATA`
/// arriving on an already reset stream (equal to the frame payload size).
pub fn late_data_credit(bytes: usize) -> u32 {
    u32::try_from(bytes).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn send_credit_blocks_and_resumes() {
        let mut c = SendCredit::new(100, 4096);
        assert_eq!(c.chunk_size(200, 16), 16);
        assert_eq!(c.chunk_size(5, 16), 5);
        while c.stream_available() >= 16 {
            assert!(c.try_consume(16));
        }
        assert_eq!(c.stream_available(), 4);
        assert_eq!(c.chunk_size(200, 16), 4);
        assert!(c.try_consume(4));
        assert_eq!(c.chunk_size(1, 16), 0);
        assert!(!c.try_consume(1));
        c.grant_stream(32);
        assert_eq!(c.chunk_size(200, 16), 16);
        assert!(c.try_consume(16));
    }

    #[test]
    fn conn_credit_bounds_all_streams() {
        let mut c = SendCredit::new(1000, 10);
        assert_eq!(c.chunk_size(100, 64), 10);
        assert!(c.try_consume(10));
        assert_eq!(c.chunk_size(100, 64), 0);
        assert!(!c.grant_conn(20));
        assert_eq!(c.chunk_size(100, 64), 20);
    }

    #[test]
    fn grant_saturates() {
        let mut c = SendCredit::new(u32::MAX - 5, u32::MAX - 1);
        assert!(c.grant_stream(10));
        assert_eq!(c.stream_available(), u32::MAX);
        assert!(c.grant_conn(10));
        assert_eq!(c.conn_available(), u32::MAX);
        assert!(!c.grant_conn(0));
    }

    #[test]
    fn recv_window_hard_limit_and_half_threshold() {
        let mut w = RecvWindow::new(100);
        assert!(w.on_data(60).is_ok());
        assert_eq!(w.available(), 40);
        assert_eq!(w.on_data(41), Err(FlowError::WindowExceeded));
        assert!(w.on_data(40).is_ok());
        assert_eq!(w.available(), 0);
        assert_eq!(w.buffered(), 100);
        // consume below half: no update
        w.on_consumed(40);
        assert_eq!(w.take_update(false), None);
        w.on_consumed(10);
        assert_eq!(w.take_update(false), Some(50));
        assert_eq!(w.take_update(false), None);
        assert_eq!(w.available(), 50);
    }

    #[test]
    fn recv_window_force_flush() {
        let mut w = RecvWindow::new(100);
        w.on_data(10).unwrap();
        w.on_consumed(10);
        assert_eq!(w.take_update(false), None);
        assert_eq!(w.take_update(true), Some(10));
        assert_eq!(w.take_update(true), None);
    }

    #[test]
    fn reset_discard_returns_buffered_and_pending() {
        let mut w = RecvWindow::new(100);
        w.on_data(80).unwrap();
        w.on_consumed(30);
        let (buffered, pending) = w.discard();
        assert_eq!(buffered, 50);
        assert_eq!(pending, 30);
        assert_eq!(w.available(), 100);
        assert_eq!(w.buffered(), 0);
    }

    #[test]
    fn late_data_credit_value() {
        assert_eq!(late_data_credit(1234), 1234);
        assert_eq!(late_data_credit(usize::MAX), u32::MAX);
    }
}
