# Key Encoding

`LmdbTimeseriesStore` exclusively uses **dictionary-interned fixed 16-byte binary keys** — there is no runtime encoding toggle and no string-prefixed payload keys.

## Payload Key Layout (`config.db_name`)

Every row in the timeseries payload database uses a stack-allocated `[u8; 16]` key:

```text
[series_id: u64 BE][timestamp_ms: u64 BE]
Bytes 0..8:  series_id.to_be_bytes()     (monotonic u64 >= 1, per DB)
Bytes 8..16: timestamp_ms.to_be_bytes()  (big-endian u64 milliseconds)
```

Properties of the fixed 16-byte layout:
- **Zero per-row heap allocations:** `encode_sample_key` returns `[u8; 16]` directly on the stack.
- **`2.5x–4x` higher B+ tree fanout:** Compact fixed-width keys dramatically increase keys per internal/leaf LMDB page compared to variable-length UTF-8 keys.
- **Register-width comparisons:** Lexicographic byte order matches numeric `(series_id, timestamp_ms)` order identically.
- **Zero child-prefix overlap:** Every `series_id` occupies a strictly disjoint `[series_id, 0]..=[series_id, u64::MAX]` slice of keyspace regardless of separators like `:`, `|`, or `/` in `series_key`.

## Metadata & Dictionary Layout (`__shared_lmdb_meta`)

All schema metadata, ID allocators, bidirectional dictionary mappings, and bounded-retention counters live in `__shared_lmdb_meta` (`META_DB_NAME`):

| Key Format | Key Size | Value Format | Purpose |
|---|---|---|---|
| `b"next_db_id"` | 10 bytes | `u32` LE (`>= 1`) | Monotonic per-environment database ID allocator |
| `b"sm2:" \|\| db_name` | `4 + len(db_name)` | 20-byte `EnvSchemaMeta` | Per-DB format header & schema epochs |
| `b"ni2:" \|\| db_id_be32` | 8 bytes | `u64` LE (`>= 1`) | Monotonic per-DB `next_series_id` allocator |
| `b"s2i:" \|\| db_id_be32 \|\| series_key` | `8 + len(series_key)` (`<= 511`) | `u64` BE `series_id` (`>= 1`) | Forward dictionary (`series_key -> series_id`) |
| `b"i2s:" \|\| db_id_be32 \|\| series_id_be64` | 16 bytes | UTF-8 `series_key` bytes | Reverse dictionary (`series_id -> series_key`) |
| `b"sc3:" \|\| db_id_be32 \|\| series_id_be64` | 16 bytes | `u64` LE sample count | Series count maintained **exclusively** for `Circular` (deleted at `0`; cleared on non-`Circular` `open()`) |

### In-Memory Caching & Allocation Discipline

- `LmdbTimeseriesStore` maintains a bounded in-memory `series_cache: Arc<RwLock<HashMap<String, u64>>>` mapping `series_key -> series_id` (`DEFAULT_SERIES_CACHE_CAPACITY = 65_536`, configurable via `StoreConfig::with_series_cache_capacity`, clearable via `LmdbTimeseriesStore::clear_series_cache`).
- New entries are inserted into `series_cache` **strictly after `wtxn.commit()` succeeds** so an aborted or rolled-back write transaction can never poison the cache with an uncommitted `series_id`.
- Reads (`max_timestamp`, `walk_from`, `load_from`, `load_from_with_limit`), deletes (`delete_range`, `delete_timestamps_batch`), and empty `replace_history` calls on unseen `series_key` values never allocate dictionary entries (`ni2:`, `s2i:`, `i2s:`).
- Writes insert `s2i:` and `i2s:` with `PutFlags::NO_OVERWRITE` to fail closed on any metadata corruption.
- Migrations verify full `s2i:` / `i2s:` bijection (matching cardinality, matching reverse entries, valid UTF-8, non-zero IDs, and `series_id < ni2`) via `load_verified_series_dictionary`.

## `series_key` Validation

`MAX_SERIES_KEY_BYTES` is **`503` bytes** (`LMDB_MAX_KEY_BYTES - 8`, reserving 8 bytes for `b"s2i:" || db_id_be32` within LMDB's 511-byte key limit).

`validate_series_key` rejects:
- Empty `series_key` (`""`)
- Any interior NUL byte (`\0`)
- Lengths exceeding **`503` bytes** (`MAX_SERIES_KEY_BYTES`)

## Per-DB 20-Byte `EnvSchemaMeta` & Fail-Closed Opening

`LmdbTimeseriesStore::open` reads `b"sm2:" || db_name.as_bytes()` from `__shared_lmdb_meta`, storing a 20-byte `EnvSchemaMeta` header:

| Byte Offset | Width | Field | Constraints |
|---|---|---|---|
| `0..4` | 4 | magic | `b"SLMD"` |
| `4..6` | 2 | `format_version` | `u16` LE, must equal `2` (`SCHEMA_FORMAT_VERSION`) |
| `6..8` | 2 | reserved | must be `[0, 0]` |
| `8..12` | 4 | `db_id` | `u32` LE, must be `>= 1` and `< next_db_id` |
| `12..16` | 4 | `schema_epoch` | `u32` LE |
| `16..20` | 4 | `min_reader_epoch` | `u32` LE, must be `<= schema_epoch` |

Opening rules:
1. **Header exists:** Any magic/length/version/reserved/`db_id`/`min_reader_epoch` invariant failure returns `LmdbError::Validation`. If `on_disk.min_reader_epoch > supported_schema_epoch`, `open()` fails with `LmdbError::SchemaEpochTooNew`.
2. **Header missing on non-empty DB:** Fails closed with `LmdbError::Validation` — headerless databases are **never** heuristic-probed.
3. **Header missing on empty DB:** Allocates the next `db_id` from `next_db_id` (starting at `1`), advances `next_db_id`, and writes the initial `EnvSchemaMeta` (`format_version: 2`, `db_id`, `schema_epoch: 0`, `min_reader_epoch: 0`) under `sm2:{db_name}`.

## Internal Key Helpers (`src/lib.rs`)

```rust
pub(crate) const fn encode_sample_key(series_id: u64, timestamp_ms: u64) -> [u8; 16];

pub(crate) const fn series_id_bounds(
    series_id: u64,
    start_ms: u64,
    end_ms: u64,
) -> ([u8; 16], [u8; 16]);

pub(crate) fn decode_sample_key(key: &[u8]) -> Result<(u64, u64), LmdbError>;

pub(crate) fn decode_sample_key_for_series(
    key: &[u8],
    expected_series_id: u64,
) -> Result<u64, LmdbError>;
```

- `series_id_bounds(series_id, start_ms, end_ms)` constructs exact inclusive 16-byte bounds `[encode_sample_key(series_id, start_ms)..=encode_sample_key(series_id, end_ms)]`.
- `decode_sample_key` rejects any key whose length is not `16` bytes or whose `series_id == 0` with `LmdbError::InvalidKey`.
- `decode_sample_key_for_series` additionally rejects any key whose `series_id != expected_series_id` with `LmdbError::InvalidKey`.

### Log Safety

`key_for_log(key)` and `sanitize_for_log(input)` return plain UTF-8 only when free of control characters; otherwise they emit `"0x"`-prefixed lowercase hex to prevent log injection.
