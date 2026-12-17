//! Logical stream lifecycle state machine (DESIGN 6.9.1).

use super::frame::StreamKind;

/// Observable lifecycle phase of a logical stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamPhase {
    Open,
    HalfClosedLocal,
    HalfClosedRemote,
    Closed,
    Reset(u32),
}

/// Per-stream lifecycle state including half-close and reset tracking.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamLifecycle {
    kind: StreamKind,
    local_fin: bool,
    remote_fin: bool,
    reset: Option<u32>,
    stop_sending: Option<u32>,
}

impl StreamLifecycle {
    pub fn new(kind: StreamKind) -> Self {
        StreamLifecycle {
            kind,
            local_fin: false,
            remote_fin: false,
            reset: None,
            stop_sending: None,
        }
    }

    pub fn kind(&self) -> StreamKind {
        self.kind
    }

    pub fn reset_code(&self) -> Option<u32> {
        self.reset
    }

    pub fn is_reset(&self) -> bool {
        self.reset.is_some()
    }

    pub fn local_fin(&self) -> bool {
        self.local_fin
    }

    pub fn remote_fin(&self) -> bool {
        self.remote_fin
    }

    pub fn phase(&self) -> StreamPhase {
        if let Some(code) = self.reset {
            return StreamPhase::Reset(code);
        }
        match (self.local_fin, self.remote_fin) {
            (false, false) => StreamPhase::Open,
            (true, false) => StreamPhase::HalfClosedLocal,
            (false, true) => StreamPhase::HalfClosedRemote,
            (true, true) => StreamPhase::Closed,
        }
    }

    /// Whether the local side may still send DATA/FIN on this stream.
    pub fn can_send_data(&self) -> bool {
        if self.reset.is_some() || self.stop_sending.is_some() {
            return false;
        }
        if self.local_fin {
            return false;
        }
        // Unidirectional streams only allow the initiator to send. The caller
        // checks direction separately via `dir_allows_send`.
        true
    }

    /// Whether the peer may still send data toward us.
    pub fn can_recv_data(&self) -> bool {
        self.reset.is_none() && !self.remote_fin
    }

    /// Mark local FIN. Returns false on duplicate FIN or reset stream.
    pub fn on_local_fin(&mut self) -> bool {
        if self.reset.is_some() || self.local_fin {
            return false;
        }
        self.local_fin = true;
        true
    }

    /// Mark remote FIN. Returns false on duplicate FIN or reset stream.
    pub fn on_remote_fin(&mut self) -> bool {
        if self.reset.is_some() || self.remote_fin {
            return false;
        }
        self.remote_fin = true;
        true
    }

    /// Apply RESET. Terminal; subsequent resets are ignored.
    pub fn on_reset(&mut self, code: u32) -> Option<u32> {
        let prev = self.reset;
        if self.reset.is_none() {
            self.reset = Some(code);
        }
        prev
    }

    /// Apply STOP_SENDING, which halts local sending only. The receive
    /// direction remains readable until FIN/RESET (DESIGN 6.9.1).
    pub fn on_stop_sending(&mut self, code: u32) {
        if self.stop_sending.is_none() {
            self.stop_sending = Some(code);
        }
    }

    /// Error code received via STOP_SENDING, if any.
    pub fn stop_sending_code(&self) -> Option<u32> {
        self.stop_sending
    }

    /// Whether the stream is fully terminated (both directions closed or reset).
    pub fn is_terminal(&self) -> bool {
        self.reset.is_some() || (self.local_fin && self.remote_fin)
    }
}

/// Directional send permission for unidirectional streams.
pub fn dir_allows_send(kind: StreamKind, local_initiator: bool) -> bool {
    match kind {
        StreamKind::Bidi => true,
        StreamKind::Uni => local_initiator,
    }
}

/// Directional receive permission for unidirectional streams.
pub fn dir_allows_recv(kind: StreamKind, local_initiator: bool) -> bool {
    match kind {
        StreamKind::Bidi => true,
        StreamKind::Uni => !local_initiator,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn half_close_and_close() {
        let mut s = StreamLifecycle::new(StreamKind::Bidi);
        assert_eq!(s.phase(), StreamPhase::Open);
        assert!(s.on_local_fin());
        assert_eq!(s.phase(), StreamPhase::HalfClosedLocal);
        assert!(!s.on_local_fin());
        assert!(s.can_recv_data());
        assert!(!s.can_send_data());
        assert!(s.on_remote_fin());
        assert_eq!(s.phase(), StreamPhase::Closed);
        assert!(s.is_terminal());
    }

    #[test]
    fn remote_fin_first() {
        let mut s = StreamLifecycle::new(StreamKind::Uni);
        assert!(s.on_remote_fin());
        assert_eq!(s.phase(), StreamPhase::HalfClosedRemote);
        assert!(!s.can_recv_data());
        assert!(!s.on_remote_fin());
    }

    #[test]
    fn reset_terminal_ignores_duplicate() {
        let mut s = StreamLifecycle::new(StreamKind::Bidi);
        assert_eq!(s.on_reset(1), None);
        assert_eq!(s.phase(), StreamPhase::Reset(1));
        assert_eq!(s.on_reset(2), Some(1));
        assert_eq!(s.reset_code(), Some(1));
        assert!(!s.on_local_fin());
        assert!(!s.on_remote_fin());
        assert!(s.is_terminal());
        // DATA after FIN handled by caller; lifecycle refuses further FIN.
    }

    #[test]
    fn stop_sending_stops_send_and_keeps_receiving() {
        let mut s = StreamLifecycle::new(StreamKind::Bidi);
        s.on_stop_sending(0x02);
        assert_eq!(s.stop_sending_code(), Some(0x02));
        assert_eq!(s.reset_code(), None);
        assert!(!s.is_reset());
        assert_eq!(s.phase(), StreamPhase::Open);
        assert!(!s.can_send_data());
        assert!(s.can_recv_data());
        assert!(!s.is_terminal());
        assert!(s.on_remote_fin());
        assert_eq!(s.phase(), StreamPhase::HalfClosedRemote);
        assert!(!s.can_recv_data());
    }

    #[test]
    fn unidirectional_direction_rules() {
        assert!(dir_allows_send(StreamKind::Uni, true));
        assert!(!dir_allows_recv(StreamKind::Uni, true));
        assert!(!dir_allows_send(StreamKind::Uni, false));
        assert!(dir_allows_recv(StreamKind::Uni, false));
        assert!(dir_allows_send(StreamKind::Bidi, false));
        assert!(dir_allows_recv(StreamKind::Bidi, false));
    }
}
