# Rotation Policies

Every `LmdbTimeseriesStore` applies its configured `RotationPolicy` automatically at the end of each mutating write inside the **same** LMDB write transaction. If trimming fails, the entire write rolls back atomically.

## `RotationPolicy` Enum

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RotationPolicy {
    Forever,
    Circular { max_count: usize },
    MaxAgeMs { max_age_ms: u64 },
}
```

| Variant | Behavior | Complexity |
|---|---|---|
| `Forever` | Retain all samples indefinitely (zero `sc3:` reads/writes) | `O(1)` metadata overhead |
| `Circular { max_count }` | Keep newest `max_count` samples per `series_key` (`max_count >= 1` enforced at `open()`) | `O(log N + excess)` |
| `MaxAgeMs { max_age_ms }` | Evict samples strictly older than `newest_ts.saturating_sub(max_age_ms)` per `series_key` (zero `sc3:` reads/writes) | `O(log N + expired)` |

## Invocation Points

`apply_rotation_policy()` runs before `wtxn.commit()` in:

- `upsert_sample`
- `upsert_batch_refs` (and `upsert_batch`)
- `replace_history`
- `restore_series_from_batches` (internal path for `postgres-sync`)

`delete_range` and `delete_timestamps_batch` also keep DB-scoped counters in sync when rows are removed (exclusively when `rotation_policy` is `RotationPolicy::Circular`).

## Implementation Details

### DB- and Series-ID-Scoped Series Counters (`sc3:`)

- Per-series counts are stored in `__shared_lmdb_meta` (`META_DB_NAME`) under a fixed 16-byte key:
  ```text
  b"sc3:" || db_id.to_be_bytes() || series_id.to_be_bytes()
  ```
  with little-endian `u64` count values.
- Scoping by `(db_id, series_id)` guarantees multiple timeseries DBs in the same environment never collide on counters for identical `series_key` strings, with no hashing overhead.
- **Zero-count deletion:** When a series count drops to `0`, `write_series_count` **deletes** the `sc3:` entry from `__shared_lmdb_meta` instead of storing `0`, preventing unbounded metadata growth for ephemeral series.
- **Non-`Circular` fast path:** `sc3:` counters are maintained **exclusively** for `RotationPolicy::Circular`. Both `RotationPolicy::Forever` and `RotationPolicy::MaxAgeMs` perform zero `sc3:` reads or writes during mutations and deletes, and `LmdbTimeseriesStore::open` clears any stale `sc3:` entries automatically when opening a non-`Circular` store.

### `Circular { max_count }`

- `LmdbTimeseriesStore::open` rejects `max_count == 0` with `LmdbError::Validation`.
- If an existing series has no `sc3:` counter yet, `get_or_init_series_count` performs a one-time key-only (`DecodeIgnore`) count within `series_id_bounds(series_id, 0, u64::MAX)`. Subsequent writes read and update the counter in `O(log N)`.
- `trim_to_max_count` checks `current_count <= max_count` first (fast no-op). Only when `excess > 0` does it open a forward `range_mut` cursor with `DecodeIgnore` and delete the oldest `excess` matching keys using `del_current()` in `O(1)` auxiliary memory. If the cursor hits EOF before `excess` rows are deleted, `trim_to_max_count` self-heals by clearing the artificially inflated `sc3:` counter.

### `MaxAgeMs { max_age_ms }`

1. `latest_series_timestamp` calls `rev_range` within `series_id_bounds(series_id, 0, u64::MAX)` using `DecodeIgnore`, returning the newest timestamp in `O(log N)`.
2. Compute `cutoff = latest.saturating_sub(max_age_ms)`. If `cutoff == 0`, return immediately.
3. Open a forward `range_mut` cursor bounded to `series_id_bounds(series_id, 0, cutoff - 1)` with `DecodeIgnore` and delete matching keys via `del_current()` (no `sc3:` counter I/O).

### Future Timestamp Skew Guard

Because `MaxAgeMs` is relative to the **series maximum timestamp** (not wall-clock time), a single corrupt timestamp far in the future would otherwise evict all valid history. Guard against this with:

```rust
let config = StoreConfig::new("metrics", RotationPolicy::MaxAgeMs { max_age_ms: 86_400_000 })
    .with_max_future_skew_ms(60_000); // reject writes > 60s ahead of current series max
```

- `check_future_skew` runs in `upsert_sample` before inserting, rejecting `incoming_ts > latest.saturating_add(max_skew)` with `LmdbError::Validation`.
- `check_batch_future_skew` runs in `upsert_batch_refs`:
  - **Existing series:** rejects if `max_batch_ts > latest.saturating_add(max_skew)`.
  - **Empty series (`samples.len() >= 2`):** sorts incoming timestamps and checks every adjacent pair; if `pair[1] > pair[0].saturating_add(max_skew)`, rejects with `LmdbError::Validation` so an initial batch cannot inject a giant jump and wipe earlier rows in the same batch.
- **Full restores bypass skew checks:** `replace_history` and PostgreSQL restores (`restore_series_from_postgres` / `restore_series_from_postgres_streaming`) intentionally bypass `max_future_skew_ms` so full historical backfills and migrations remain unrestricted.

## Key Ordering Guarantee

Fixed 16-byte keys (`[series_id: u64 BE][timestamp_ms: u64 BE]`) sort numerically by `(series_id, timestamp_ms)` under LMDB's byte comparator with zero prefix overlap between series. Every cursor loop validates keys with `decode_sample_key_for_series`, failing fast with `LmdbError::InvalidKey` on any malformed or mismatched key.
