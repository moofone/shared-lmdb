# Key Encoding

Timeseries keys in `LmdbTimeseriesStore` combine a `series_key` string, a 1-byte separator, and an encoded `u64` millisecond timestamp.

In `v0.2.0`, key encoding is configured **at runtime** via `KeyEncoding` and persisted inside `__shared_lmdb_meta` (`META_DB_NAME`). The `binary-keys` Cargo feature is a deprecated additive no-op.

## Modes

```rust
#[non_exhaustive]
#[repr(u8)]
pub enum KeyEncoding {
    AsciiPadded20 = 1, // default
    BinaryBe64 = 2,
}
```

### `KeyEncoding::AsciiPadded20` (default)

```text
"{series_key}:{timestamp_ms:020}"  (UTF-8 bytes)
Example: b"BTCUSDT:00000000001234567890"
```

- Separator: `b':'` (`0x3A`)
- Timestamp: 20 zero-padded ASCII decimal digits

### `KeyEncoding::BinaryBe64`

```text
series_key_bytes | 0x7C | timestamp_ms.to_be_bytes()
Example (ts = 42): b"BTCUSDT|\x00\x00\x00\x00\x00\x00\x00\x2A"
```

- Separator: `b'|'` (`0x7C`)
- Timestamp: 8-byte big-endian `u64`

Select with `StoreConfig::new_binary(db_name, policy)` or `StoreConfig::new(db_name, policy).with_key_encoding(KeyEncoding::BinaryBe64)`.

## Comparison

| Property | `AsciiPadded20` | `BinaryBe64` |
|---|---|---|
| Discriminant tag | `1` | `2` |
| Separator byte | `:` (`0x3A`) | `\|` (`0x7C`) |
| Timestamp width | 20 bytes | 8 bytes |
| Total key size | `series_key.len() + 21` | `series_key.len() + 9` |
| Human-readable | Yes | No |
| Lexicographic == chronological | Yes | Yes |
| Encode/decode cost | `format!` / `str::parse` | `to_be_bytes` / `from_be_bytes` |

## Persistence & Legacy Probing

`LmdbTimeseriesStore::open` reads `schema_meta_v1` (`EnvSchemaMeta`, 16 bytes, magic `SLMD`) from `__shared_lmdb_meta`:

1. **Header exists:** If `on_disk != requested`, `open()` fails closed with `LmdbError::KeyEncodingMismatch`.
2. **No header (new or `v0.1.0` DB):** If the payload DB is non-empty, `detect_legacy_encoding_in_txn` samples up to 64 keys. If they unambiguously match `AsciiPadded20` or `BinaryBe64` and disagree with the requested encoding, `open()` returns `LmdbError::KeyEncodingMismatch`. Otherwise it initializes `EnvSchemaMeta` with the requested encoding.

## Internal Key Helpers (`src/lib.rs`)

```rust
pub(crate) fn encode_key_with(
    series_key: &str,
    timestamp_ms: u64,
    encoding: KeyEncoding,
) -> Vec<u8>;

pub(crate) fn series_prefix_with(series_key: &str, encoding: KeyEncoding) -> Vec<u8>;

pub(crate) fn series_bounds_with(
    series_key: &str,
    start_ms: u64,
    end_ms: u64,
    encoding: KeyEncoding,
) -> (Vec<u8>, Vec<u8>);

pub(crate) fn parse_timestamp_from_key_with(
    key: &[u8],
    series_key: &str,
    encoding: KeyEncoding,
) -> Result<Option<u64>, LmdbError>;
```

### Key Range Seeking

`series_bounds_with(series_key, start_ms, end_ms, encoding)` constructs exact inclusive bounds `[encode_key_with(series_key, start_ms, encoding)..=encode_key_with(series_key, end_ms, encoding)]`. Full-series scans and `latest_series_timestamp` seek directly within `[encode_key(0)..=encode_key(u64::MAX)]` rather than scanning unrelated keys.

### Safe Parsing (`Result<Option<u64>, LmdbError>`)

`parse_timestamp_from_key_with` returns:

- `Ok(Some(ts))` — key starts with `series_key + separator` and has an exact-width valid timestamp suffix (8 bytes for `BinaryBe64`, 20 ASCII digits for `AsciiPadded20`).
- `Ok(None)` — key belongs to a different prefix, has the wrong suffix length, or contains non-digit bytes (e.g., `+000...` or child-series keys). Scan loops skip these cleanly instead of failing.
- `Err(LmdbError::InvalidKey(_))` — unexpected UTF-8 or integer overflow on a 20-digit all-ASCII-digit suffix (e.g. `> u64::MAX`).

### Log Safety

`key_for_log(key)` and `sanitize_for_log(input)` return plain UTF-8 only when free of control characters; otherwise they emit `"0x"`-prefixed lowercase hex to prevent log injection.
