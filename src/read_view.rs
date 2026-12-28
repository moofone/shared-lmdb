//! A read snapshot that can be kept open while writes go on.

use crate::{LmdbError, LmdbMultiDbReadTxn, LmdbMultiDbStore};
use std::sync::{Arc, Mutex, PoisonError};

/// One committed state of a [`LmdbMultiDbStore`], readable until this value is
/// dropped. It may move between threads and never blocks a writer.
///
/// Pages that writers replace meanwhile cannot be reused, so the file fills. A
/// long-lived holder sets [`LmdbMultiDbStore::when_full`] and drops the view
/// there.
pub struct LmdbMultiDbReadView {
    rtxn: heed::RoTxn<'static, heed::WithoutTls>,
    store: LmdbMultiDbStore,
}

/// Shared by the clones of a store.
#[derive(Clone, Default)]
pub(crate) struct WhenFull(Arc<Mutex<Option<Arc<EndView>>>>);

type EndView = dyn Fn(&LmdbMultiDbStore) + Send + Sync;

impl WhenFull {
    /// Returns whether a function is set.
    pub(crate) fn run(&self, store: &LmdbMultiDbStore) -> bool {
        let end_view = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        end_view.map(|end_view| end_view(store)).is_some()
    }
}

impl std::fmt::Debug for LmdbMultiDbReadView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LmdbMultiDbReadView")
            .field("store", &self.store)
            .field("txn_id", &self.rtxn.id())
            .finish()
    }
}

impl LmdbMultiDbStore {
    /// Opens a view of the last committed state.
    pub fn open_read_view(&self) -> Result<LmdbMultiDbReadView, LmdbError> {
        let rtxn = self
            .env
            .clone()
            .static_read_txn()
            .map_err(|source| LmdbError::Heed {
                context: format!("failed to open {} read view", self.label),
                source,
            })?;
        Ok(LmdbMultiDbReadView {
            rtxn,
            store: self.clone(),
        })
    }

    /// Sets what [`Self::write_transaction_with_retry`] calls when it found the
    /// map full, before it runs once more. `end_view` drops the views that hold
    /// back free pages, and returns once they are gone. It replaces the one set
    /// before, for all clones of this store. It gets the store as an argument,
    /// as owning a clone would keep the store open for ever.
    pub fn when_full(&self, end_view: impl Fn(&Self) + Send + Sync + 'static) {
        *self
            .when_full
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(end_view));
    }

    /// Bytes at the end of the map that were never used. LMDB takes free pages
    /// inside the file first, so this shrinks only once those are used up.
    pub fn never_used_bytes(&self) -> u64 {
        let info = self.env.info();
        let used = (info.last_page_number as u64)
            .saturating_add(1)
            .saturating_mul(u64::from(self.env.stat().page_size));
        (info.map_size as u64).saturating_sub(used)
    }
}

impl LmdbMultiDbReadView {
    /// Reads from this view.
    pub fn txn(&self) -> LmdbMultiDbReadTxn<'_> {
        LmdbMultiDbReadTxn {
            label: &self.store.label,
            dbs: &self.store.dbs,
            rtxn: &self.rtxn,
        }
    }
}
