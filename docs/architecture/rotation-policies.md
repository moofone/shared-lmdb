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
| `Forever` | Retain all samples indefinitely | `O(1)` |
| `Circular { max_count }` | Keep newest `max_count` samples per `series_key` (`max_count >= 1` enforced at `open()`) | `O(log N + excess)` |
| `MaxAgeMs { max_age_ms }` | Evict samples strictly older than `newest_ts.saturating_sub(max_age_ms)` per `series_key` | `O(log N + expired)` |

## Invocation Points

`apply_rotation_policy()` runs before `wtxn.commit()` in:

- `upsert_sample`
- `upsert_batch_refs` (and `upsert_batch`)
- `replace_history`

`delete_range` and `delete_timestamps_batch` also keep per-series counters in sync when rows are removed.

## Implementation Details

### `Circular { max_count }` — Per-Series Counters

- `LmdbTimeseriesStore::open` rejects `max_count == 0` with `LmdbError::Validation`.
- Per-series counts are stored in `__shared_lmdb_meta` (`META_DB_NAME`) under key `b"sc1:" || blake3(series_key.as_bytes())` as little-endian `u64`.
- On first mutation of a legacy series without a counter, `get_or_init_series_count` performs a one-time key-only (`DecodeIgnore`) count within `[encode_key(0)..=encode_key(u64::MAX)]`. Subsequent writes read and update the counter in `O(log N)`.
- `trim_to_max_count` checks `current_count <= max_count` first (fast no-op). Only when `excess > 0` does it open a forward `range_mut` cursor with `DecodeIgnore` and delete the oldest `excess` matching keys using `del_current()` in `O(1)` auxiliary memory.

### `MaxAgeMs { max_age_ms }` — Reverse-Tail Lookup + Forward Delete

1. `latest_series_timestamp` calls `rev_range` within `[encode_key(0)..=encode_key(u64::MAX)]` using `DecodeIgnore`, returning the newest timestamp in `O(log N)`.
2. Compute `cutoff = latest.saturating_sub(max_age_ms)`. If `cutoff == 0`, return immediately.
3. Open a forward `range_mut` cursor bounded to `[encode_key(0)..=encode_key(cutoff - 1)]` with `DecodeIgnore` and delete matching keys via `del_current()`.
4. Decrement the series counter in `__shared_lmdb_meta` by the number of deleted rows.

### Future Timestamp Skew Guard

Because `MaxAgeMs` is relative to the **series maximum timestamp** (not wall-clock time), a single corrupt timestamp far in the future would otherwise evict all valid history. Guard against this with:

```rust
let config = StoreConfig::new_binary("metrics", RotationPolicy::MaxAgeMs { max_age_ms: 86_400_000 })
    .with_max_future_skew_ms(60_000); // reject writes > 60s ahead of current series max
```

`check_future_skew` runs inside the write transaction before inserting rows in `upsert_sample` and `upsert_batch_refs`, returning `LmdbError::Validation` on violation.

## Key Ordering Guarantee

Both `KeyEncoding::AsciiPadded20` (`{series_key}:{timestamp_ms:020}`) and `KeyEncoding::BinaryBe64` (`{series_key}|{timestamp_ms.to_be_bytes()}`) sort chronologically under LMDB's byte comparator. Every scan filters keys with `parse_timestamp_from_key_with` so non-matching prefixes or suffixes are safely skipped.
