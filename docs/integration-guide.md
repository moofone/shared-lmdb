# LLM & AI Workload Integration Guide

Practical schema patterns for using `shared-lmdb` `v0.2.0` in LLM and AI applications: conversation history, exact-key embedding caches, token usage tracking, and agent memory.

## On-Disk Key Layout (`v0.2.0`)

`LmdbTimeseriesStore` exclusively uses **dictionary-interned fixed 16-byte binary keys** — there is no encoding mode flag to configure:

```toml
[dependencies]
shared-lmdb = { git = "https://github.com/moofone/shared-lmdb", tag = "v0.2.0" }
```

- Payload keys are fixed `[u8; 16]` values: `[series_id: u64 BE][timestamp_ms: u64 BE]`.
- `series_key` strings are interned per database in `__shared_lmdb_meta` (`s2i:` / `i2s:` / `ni2:`), with `series_id` cached in memory after `wtxn.commit()` succeeds.
- Maximum `series_key` length: **`MAX_SERIES_KEY_BYTES` (`503` bytes)** — non-empty UTF-8 with no interior NUL bytes (`\0`).
- Database metadata is persisted per database in `__shared_lmdb_meta` under `sm2:{db_name}` (`format_version = 2`, 20-byte `EnvSchemaMeta`). Opening a non-empty database missing `sm2:{db_name}` or with a mismatched format/header fails closed with `LmdbError::Validation`.

## Quick Start

```rust
use shared_lmdb::{
    DurabilityMode, LmdbTimeseriesStore, RotationPolicy, StoreConfig, resolve_data_dir,
};
use std::path::Path;

fn main() -> Result<(), shared_lmdb::LmdbError> {
    let data_dir = resolve_data_dir(Path::new("./data"), "MY_APP_LMDB_DIR");

    let config = StoreConfig::new("chat_history", RotationPolicy::Circular { max_count: 500 })
        .with_durability(DurabilityMode::NoSync); // call force_sync() before durable external acks
    let store = LmdbTimeseriesStore::open(&data_dir, config, "chat-store")?;

    let payload = br#"{"role":"user","content":"Hello"}"#;
    let ts_ms = 1_713_523_200_000_u64;
    store.upsert_sample("session-42", ts_ms, payload, |_| Ok(()))?;

    let rows = store.load_from("session-42", 0)?;
    for (timestamp, data) in &rows {
        println!("ts={timestamp} payload={}", String::from_utf8_lossy(data));
    }
    Ok(())
}
```

## Schema Design Patterns

### 1. Conversation History (`LmdbTimeseriesStore`)

Store each conversation session under its own `series_key`. Use `RotationPolicy::Circular` to bound history length in `O(log N + excess)`.

```rust
use shared_lmdb::{LmdbError, LmdbTimeseriesStore};

fn append_turn(
    store: &LmdbTimeseriesStore,
    session_id: &str,
    ts_ms: u64,
    serialized_message: &[u8],
) -> Result<(), LmdbError> {
    store.upsert_sample(session_id, ts_ms, serialized_message, |_| Ok(()))
}

fn load_recent_turns(
    store: &LmdbTimeseriesStore,
    session_id: &str,
    from_ms: u64,
    limit: usize,
) -> Result<Vec<(u64, Vec<u8>)>, LmdbError> {
    store.load_from_with_limit(session_id, from_ms, limit)
}
```

### 2. Embedding Cache (`LmdbMultiDbStore` — Exact Key Lookup)

Use **`LmdbMultiDbStore`** — not `LmdbTimeseriesStore::load_from` — for embedding caches!

`load_from(series_key, ts)` performs a **`>=` range scan**, which returns the next hash on a cache miss (wrong embedding) and collides on 64-bit `DefaultHasher` values (which are also unstable across Rust versions). Use a collision-resistant hash (`blake3`) as an exact key in `LmdbMultiDbStore`.

> **Note:** `shared-lmdb` does not re-export `blake3`. Downstream crates calling `blake3::hash` directly must add `blake3 = "1"` to their own `Cargo.toml`.

```rust
use shared_lmdb::{LmdbError, LmdbMultiDbStore, MultiDbStoreConfig};
use std::path::Path;

fn embedding_key(model: &str, text: &str) -> Vec<u8> {
    let digest = blake3::hash(text.as_bytes());
    let mut key = Vec::with_capacity(model.len() + 1 + 32);
    key.extend_from_slice(model.as_bytes());
    key.push(b':');
    key.extend_from_slice(digest.as_bytes());
    key
}

fn open_cache(path: &Path) -> Result<LmdbMultiDbStore, LmdbError> {
    LmdbMultiDbStore::open(path, MultiDbStoreConfig::new(["embeddings"]), "emb-cache")
}

fn store_embedding(
    cache: &LmdbMultiDbStore,
    model: &str,
    text: &str,
    embedding: &[f32],
) -> Result<(), LmdbError> {
    let key = embedding_key(model, text);
    let mut payload = Vec::with_capacity(embedding.len() * 4);
    for &f in embedding {
        payload.extend_from_slice(&f.to_le_bytes());
    }
    cache.write_transaction(|tx| tx.put("embeddings", &key, &payload))
}

fn lookup_embedding(
    cache: &LmdbMultiDbStore,
    model: &str,
    text: &str,
) -> Result<Option<Vec<f32>>, LmdbError> {
    let key = embedding_key(model, text);
    cache.read_transaction(|tx| {
        let Some(raw) = tx.get_borrowed("embeddings", &key)? else {
            return Ok(None); // exact miss returns None
        };
        if !raw.len().is_multiple_of(4) {
            return Err(LmdbError::Validation("corrupt embedding byte length".into()));
        }
        let mut out = Vec::with_capacity(raw.len() / 4);
        for chunk in raw.chunks_exact(4) {
            let bytes: [u8; 4] = chunk
                .try_into()
                .map_err(|_| LmdbError::Validation("corrupt embedding byte length".into()))?;
            out.push(f32::from_le_bytes(bytes));
        }
        Ok(Some(out))
    })
}
```

### 3. Token Usage Tracking (`LmdbTimeseriesStore`)

Track per-model token consumption chronologically and stream rows with `walk_from` to avoid allocating an entire window in memory:

```rust
use shared_lmdb::{LmdbError, LmdbTimeseriesStore};
use std::ops::ControlFlow;

fn record_usage(
    store: &LmdbTimeseriesStore,
    model_id: &str,
    request_ts_ms: u64,
    usage_payload: &[u8],
) -> Result<(), LmdbError> {
    store.upsert_sample(model_id, request_ts_ms, usage_payload, |_| Ok(()))
}

fn count_requests_since(
    store: &LmdbTimeseriesStore,
    model_id: &str,
    since_ms: u64,
) -> Result<u64, LmdbError> {
    let mut count = 0_u64;
    store.walk_from(model_id, since_ms, |_ts, _raw| {
        count += 1;
        Ok(ControlFlow::Continue(()))
    })?;
    Ok(count)
}
```

### 4. Agent Memory (Composite `series_key`)

Partition memory streams with composite `series_key` values using `::` or `/` as your delimiter (e.g. `"agent-7::episodes"`, `"agent-7/reflections"`, `"agent-7::tool_calls"`):

```rust
use shared_lmdb::{LmdbError, LmdbTimeseriesStore};

fn memory_series_key(agent_id: &str, memory_type: &str) -> String {
    format!("{agent_id}::{memory_type}")
}

fn record_event(
    store: &LmdbTimeseriesStore,
    agent_id: &str,
    event_type: &str,
    ts_ms: u64,
    event_data: &[u8],
) -> Result<(), LmdbError> {
    store.upsert_sample(&memory_series_key(agent_id, event_type), ts_ms, event_data, |_| Ok(()))
}

fn recall(
    store: &LmdbTimeseriesStore,
    agent_id: &str,
    event_type: &str,
    from_ms: u64,
) -> Result<Vec<(u64, Vec<u8>)>, LmdbError> {
    store.load_from(&memory_series_key(agent_id, event_type), from_ms)
}
```

**Composite key freedom:** Because `series_key` values are dictionary-interned into monotonic `u64` IDs before encoding `[series_id: u64 BE][timestamp_ms: u64 BE]`, you can freely use `:`, `|`, `/`, or any non-NUL UTF-8 delimiter in `series_key` with **zero** child-prefix range overlap and zero skip overhead during scans.

Remember the `series_key` limit: **`MAX_SERIES_KEY_BYTES` (`503` bytes)**, non-empty UTF-8, no interior NUL bytes (`\0`).

## Rotation Strategies

- **`RotationPolicy::Circular { max_count }`**: Rolling context window per `series_key` (`max_count >= 1`). Maintained via `sc3:{db_id_be32}{series_id_be64}` counters in `__shared_lmdb_meta` (`O(log N + excess)`).
- **`RotationPolicy::MaxAgeMs { max_age_ms }`**: Evicts samples older than `newest_ts - max_age_ms` per `series_key` with zero `sc3:` reads/writes. Combine with `StoreConfig::with_max_future_skew_ms(skew_ms)` so a bad future clock jump cannot wipe valid history (also checks sorted-adjacent gaps on empty-series batch writes).
- **`RotationPolicy::Forever`**: Unlimited retention for audit logs or permanent memory with zero `sc3:` reads/writes.

> **Map size headroom for full-series restores:** When calling `replace_history`, self-replacing snapshot installs, or PostgreSQL restores on large series, provision at least **`2x` the largest working set** in `map_size_bytes` because LMDB retains old pages under copy-on-write until the replacement transaction commits.

## Batch Ingestion & Conflict Resolution

Use `upsert_batch` / `upsert_batch_refs` to commit many samples in a single LMDB write transaction:

```rust
use shared_lmdb::{LmdbError, LmdbTimeseriesStore};

fn restore_from_refs(
    store: &LmdbTimeseriesStore,
    session_id: &str,
    turns: &[(u64, &[u8])],
) -> Result<(), LmdbError> {
    store.upsert_batch_refs(session_id, turns, |ts, existing, incoming| {
        if incoming == existing {
            return Ok(());
        }
        Err(LmdbError::Conflict(format!("conflicting write at ts={ts}")))
    })
}
```

If the callback returns `Err(...)` for any row, the entire transaction rolls back with no partial writes.

## Durability & Data Directory

- Call `store.force_sync()?` before returning a durable ack to callers when using the default `DurabilityMode::NoSync`, or configure `.with_durability(DurabilityMode::Sync)`.
- Use `resolve_data_dir(Path::new("./data"), "LMDB_DATA_DIR")` to support container path overrides via environment variables.
