//! A read snapshot that can be kept open while writes go on.

use crate::{LmdbError, LmdbMultiDbReadTxn, LmdbMultiDbStore};

/// One committed state of a [`LmdbMultiDbStore`], readable until this value is
/// dropped. It may move between threads and never blocks a writer.
///
/// Pages that writers replace meanwhile cannot be reused, so the file fills. A
/// long-lived holder must watch [`LmdbMultiDbStore::never_used_bytes`] and drop
/// the view in time.
pub struct LmdbMultiDbReadView {
    rtxn: heed::RoTxn<'static, heed::WithoutTls>,
    store: LmdbMultiDbStore,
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
