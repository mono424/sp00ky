//! The `session::id()`s of the sockets a client has had, oldest first.
//!
//! An edge of a view names the socket that registered the view, which need not
//! be the one now open, so the LIVE query is filtered to all of them (see
//! `list_ref_live`). An id that is missing here would cost the changes of every
//! row whose edge names it: such a list says so ([`UNKNOWN_SOCKET`]), and the
//! LIVE of a user's own table then goes without the filter.

/// Stands in the list for sockets whose id it does not have. No session has
/// this id.
pub const UNKNOWN_SOCKET: &str = "unknown";

/// More reconnects than that within the life of a view are left to the
/// unfiltered LIVE.
pub const MAX_SESSION_IDS: usize = 128;

#[derive(Debug, Default)]
pub struct SessionIds {
    seen: Vec<String>,
    /// A socket is open that has not said its id.
    silent: bool,
    /// An id is missing from `seen`.
    lost: bool,
}

impl SessionIds {
    /// A socket opened.
    pub fn opened(&mut self) {
        self.lost |= self.silent;
        self.silent = true;
    }

    /// The socket now open said its id.
    pub fn learned(&mut self, sid: String) {
        self.silent = false;
        if self.seen.contains(&sid) {
            return;
        }
        self.seen.push(sid);
        if self.seen.len() > MAX_SESSION_IDS {
            self.seen.remove(0);
            self.lost = true;
        }
    }

    pub fn list(&self) -> Vec<String> {
        self.lost
            .then(|| UNKNOWN_SOCKET.to_string())
            .into_iter()
            .chain(self.seen.iter().cloned())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_every_socket_once_and_says_when_one_is_missing() {
        let mut ids = SessionIds::default();
        ids.opened();
        // The one open needs no id: the server knows who asks.
        assert!(ids.list().is_empty());
        ids.learned("a".into());
        ids.learned("a".into());
        ids.opened();
        assert_eq!(ids.list(), ["a"]);
        // It closed without a word.
        ids.opened();
        ids.learned("c".into());
        assert_eq!(ids.list(), [UNKNOWN_SOCKET, "a", "c"]);
    }

    #[test]
    fn says_so_when_there_were_too_many() {
        let mut ids = SessionIds::default();
        for i in 0..=MAX_SESSION_IDS {
            assert!(!ids.list().iter().any(|sid| sid == UNKNOWN_SOCKET));
            ids.opened();
            ids.learned(format!("s{i}"));
        }
        assert_eq!(ids.list().len(), MAX_SESSION_IDS + 1);
        assert_eq!(ids.list()[..2], [UNKNOWN_SOCKET, "s1"]);
    }
}
