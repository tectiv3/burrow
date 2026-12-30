//! Live admitted connections, by connection id, for revocation and policy
//! eviction. A close signal reaches the connection's own loop, which writes
//! the close frame through its writer task; no lock is held across an await.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::mpsc;

use crate::access_store::AccessRoute;
use crate::auth::AuthMethod;

pub const AUTH_CLOSE_CODE: u16 = 4401;

pub type ConnectionId = u64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloseSignal {
    pub code: u16,
    pub reason: String,
}

/// What a live connection is bound to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionView {
    pub account_id: String,
    pub credential_id: Option<String>,
    pub device_key: Option<String>,
    pub auth_method: AuthMethod,
    pub route: AccessRoute,
    pub session_id: Option<String>,
}

#[derive(Debug)]
struct ConnectionRecord {
    view: ConnectionView,
    close: mpsc::UnboundedSender<CloseSignal>,
}

#[derive(Debug, Default)]
pub struct ConnectionRegistry {
    next_id: AtomicU64,
    entries: Mutex<HashMap<ConnectionId, ConnectionRecord>>,
}

pub struct ConnectionHandle {
    registry: Arc<ConnectionRegistry>,
    id: ConnectionId,
}

impl std::fmt::Debug for ConnectionHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionHandle")
            .field("id", &self.id)
            .finish()
    }
}

impl ConnectionHandle {
    pub fn id(&self) -> ConnectionId {
        self.id
    }

    pub fn set_session_id(&self, session_id: Option<String>) {
        self.registry.set_session_id(self.id, session_id);
    }
}

impl Drop for ConnectionHandle {
    fn drop(&mut self) {
        self.registry.unregister(self.id);
    }
}

impl ConnectionRegistry {
    fn lock(&self) -> MutexGuard<'_, HashMap<ConnectionId, ConnectionRecord>> {
        self.entries
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// Registers an admitted connection. The returned handle unregisters it on
    /// drop; the receiver yields a close signal when another task closes it.
    pub fn register(
        self: &Arc<Self>,
        view: ConnectionView,
    ) -> (ConnectionHandle, mpsc::UnboundedReceiver<CloseSignal>) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        let (close, close_rx) = mpsc::unbounded_channel();
        self.lock().insert(id, ConnectionRecord { view, close });
        (
            ConnectionHandle {
                registry: Arc::clone(self),
                id,
            },
            close_rx,
        )
    }

    fn unregister(&self, id: ConnectionId) {
        self.lock().remove(&id);
    }

    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    pub fn snapshot(&self) -> Vec<(ConnectionId, ConnectionView)> {
        let entries = self.lock();
        let mut snapshot: Vec<(ConnectionId, ConnectionView)> = entries
            .iter()
            .map(|(id, record)| (*id, record.view.clone()))
            .collect();
        snapshot.sort_by_key(|(id, _)| *id);
        snapshot
    }

    pub fn set_session_id(&self, id: ConnectionId, session_id: Option<String>) {
        let mut entries = self.lock();
        if let Some(record) = entries.get_mut(&id) {
            record.view.session_id = session_id;
        }
    }

    /// Binds a connection to a device credential enrolled after admission
    /// (policy change auto-enrollment), so revocation finds the socket.
    pub fn adopt_credential(&self, id: ConnectionId, credential_id: &str) {
        let mut entries = self.lock();
        if let Some(record) = entries.get_mut(&id) {
            record.view.credential_id = Some(credential_id.to_string());
            if record.view.auth_method == AuthMethod::Unprotected {
                record.view.auth_method = AuthMethod::Credential;
            }
        }
    }

    fn close_where(
        &self,
        reason: &str,
        should_close: impl Fn(ConnectionId, &ConnectionView) -> bool,
    ) -> usize {
        let mut entries = self.lock();
        let ids: Vec<ConnectionId> = entries
            .iter()
            .filter(|(id, record)| should_close(**id, &record.view))
            .map(|(id, _)| *id)
            .collect();
        let mut closed = 0;
        for id in ids {
            if let Some(record) = entries.remove(&id) {
                let _ = record.close.send(CloseSignal {
                    code: AUTH_CLOSE_CODE,
                    reason: reason.to_string(),
                });
                closed += 1;
            }
        }
        closed
    }

    /// Closes every connection admitted with `credential_id` with 4401.
    pub fn close_credential(&self, credential_id: &str, reason: &str) -> usize {
        self.close_where(reason, |_, view| {
            view.credential_id.as_deref() == Some(credential_id)
        })
    }

    /// Closes every connection belonging to `account_id` with 4401.
    pub fn close_account(&self, account_id: &str, reason: &str) -> usize {
        self.close_where(reason, |_, view| view.account_id == account_id)
    }

    /// Closes every connection bound to `device_key` with 4401.
    pub fn close_device_key(&self, device_key: &str, reason: &str) -> usize {
        self.close_where(reason, |_, view| {
            view.device_key.as_deref() == Some(device_key)
        })
    }

    /// Closes every connection carrying `session_id` with 4401.
    pub fn close_session(&self, session_id: &str, reason: &str) -> usize {
        self.close_where(reason, |_, view| {
            view.session_id.as_deref() == Some(session_id)
        })
    }

    /// Closes the listed live connections with 4401.
    pub fn close_ids(&self, ids: &[ConnectionId], reason: &str) -> usize {
        self.close_where(reason, |id, _| ids.contains(&id))
    }

    /// Closes live unprotected connections except `except`, returning how
    /// many were evicted.
    pub fn evict_unprotected(&self, except: Option<ConnectionId>, reason: &str) -> usize {
        self.close_where(reason, |id, view| {
            view.auth_method == AuthMethod::Unprotected && Some(id) != except
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(account: &str, auth: AuthMethod) -> ConnectionView {
        ConnectionView {
            account_id: account.to_string(),
            credential_id: (auth == AuthMethod::Credential).then(|| "cred_1".to_string()),
            device_key: None,
            auth_method: auth,
            route: AccessRoute::Local,
            session_id: None,
        }
    }

    #[test]
    fn closes_matching_records_and_counts_evictions() {
        let registry = Arc::new(ConnectionRegistry::default());
        let (a, mut a_rx) = registry.register(view("owner", AuthMethod::Unprotected));
        let (b, mut b_rx) = registry.register(view("owner", AuthMethod::Unprotected));
        let (c, mut c_rx) = registry.register(view("acc_1", AuthMethod::Credential));
        assert_eq!(registry.len(), 3);

        assert_eq!(
            registry.evict_unprotected(Some(a.id()), "Authentication required"),
            1
        );
        assert_eq!(
            b_rx.try_recv().unwrap(),
            CloseSignal {
                code: AUTH_CLOSE_CODE,
                reason: "Authentication required".into()
            }
        );
        assert!(a_rx.try_recv().is_err());
        assert!(c_rx.try_recv().is_err());

        c.set_session_id(Some("sess_1".into()));
        assert_eq!(registry.close_session("sess_1", "Session evicted"), 1);
        assert_eq!(
            c_rx.try_recv().unwrap(),
            CloseSignal {
                code: AUTH_CLOSE_CODE,
                reason: "Session evicted".into()
            }
        );
        assert_eq!(registry.len(), 1);
        assert_eq!(registry.close_ids(&[a.id()], "Session evicted"), 1);
        assert_eq!(
            a_rx.try_recv().unwrap(),
            CloseSignal {
                code: AUTH_CLOSE_CODE,
                reason: "Session evicted".into()
            }
        );
        assert!(registry.is_empty());
        drop((b, c));
    }
}
