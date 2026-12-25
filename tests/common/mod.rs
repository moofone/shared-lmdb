#![allow(dead_code)]

use shared_lmdb::META_DB_NAME;

pub const SM2_PREFIX: &[u8] = b"sm2:";
pub const S2I_PREFIX: &[u8] = b"s2i:";
pub const I2S_PREFIX: &[u8] = b"i2s:";
pub const NI2_PREFIX: &[u8] = b"ni2:";
pub const SC3_PREFIX: &[u8] = b"sc3:";

pub fn encode_sm2_key(db_name: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(SM2_PREFIX.len() + db_name.len());
    key.extend_from_slice(SM2_PREFIX);
    key.extend_from_slice(db_name.as_bytes());
    key
}

pub fn encode_sm2_v2(db_id: u32, schema_epoch: u32, min_reader_epoch: u32) -> [u8; 20] {
    let mut raw = [0_u8; 20];
    raw[0..4].copy_from_slice(b"SLMD");
    raw[4..6].copy_from_slice(&2_u16.to_le_bytes());
    raw[6..8].copy_from_slice(&[0, 0]);
    raw[8..12].copy_from_slice(&db_id.to_le_bytes());
    raw[12..16].copy_from_slice(&schema_epoch.to_le_bytes());
    raw[16..20].copy_from_slice(&min_reader_epoch.to_le_bytes());
    raw
}

pub fn encode_s2i_key(db_id: u32, series_key: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(8 + series_key.len());
    key.extend_from_slice(S2I_PREFIX);
    key.extend_from_slice(&db_id.to_be_bytes());
    key.extend_from_slice(series_key.as_bytes());
    key
}

pub fn encode_i2s_key(db_id: u32, series_id: u64) -> [u8; 16] {
    let mut key = [0_u8; 16];
    key[0..4].copy_from_slice(I2S_PREFIX);
    key[4..8].copy_from_slice(&db_id.to_be_bytes());
    key[8..16].copy_from_slice(&series_id.to_be_bytes());
    key
}

pub fn encode_ni2_key(db_id: u32) -> [u8; 8] {
    let mut key = [0_u8; 8];
    key[0..4].copy_from_slice(NI2_PREFIX);
    key[4..8].copy_from_slice(&db_id.to_be_bytes());
    key
}

pub fn encode_sc3_key(db_id: u32, series_id: u64) -> [u8; 16] {
    let mut key = [0_u8; 16];
    key[0..4].copy_from_slice(SC3_PREFIX);
    key[4..8].copy_from_slice(&db_id.to_be_bytes());
    key[8..16].copy_from_slice(&series_id.to_be_bytes());
    key
}

pub fn encode_sample_key_16(series_id: u64, ts: u64) -> [u8; 16] {
    let mut key = [0_u8; 16];
    key[0..8].copy_from_slice(&series_id.to_be_bytes());
    key[8..16].copy_from_slice(&ts.to_be_bytes());
    key
}

pub fn read_db_id(env: &heed::Env<heed::WithoutTls>, db_name: &str) -> u32 {
    let rtxn = env.read_txn().expect("rtxn");
    let meta_db = env
        .open_database::<heed::types::Bytes, heed::types::Bytes>(&rtxn, Some(META_DB_NAME))
        .expect("open meta")
        .expect("meta exists");
    let key = encode_sm2_key(db_name);
    let raw = meta_db
        .get(&rtxn, key.as_slice())
        .expect("get sm2")
        .expect("sm2 exists");
    assert_eq!(raw.len(), 20);
    assert_eq!(&raw[0..4], b"SLMD");
    assert_eq!(u16::from_le_bytes([raw[4], raw[5]]), 2);
    assert_eq!(&raw[6..8], &[0, 0]);
    u32::from_le_bytes(raw[8..12].try_into().unwrap())
}
