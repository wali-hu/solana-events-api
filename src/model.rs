//! Domain types shared by the listener, store and API (SPEC §1).

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Event kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Transfer,
    Burn,
}

impl Kind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Kind::Transfer => "transfer",
            Kind::Burn => "burn",
        }
    }
}

impl std::str::FromStr for Kind {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "transfer" => Ok(Kind::Transfer),
            "burn" => Ok(Kind::Burn),
            _ => Err(()),
        }
    }
}

/// An event extracted from a transaction, not yet stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewEvent {
    pub signature: String,
    pub slot: i64,
    pub block_time: Option<DateTime<Utc>>,
    pub ix_index: i16,
    pub inner_index: Option<i16>,
    /// Position inside an SPL Token `batch` instruction; `None` if not batched (R25, proposed).
    pub batch_index: Option<i16>,
    pub kind: Kind,
    pub mint: String,
    pub amount: u64,
    pub decimals: Option<i16>,
    pub source: String,
    pub destination: Option<String>,
    pub authority: Option<String>,
}

/// A stored event, as returned by REST and WS. `amount` is serialized as a decimal string.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub id: i64,
    pub signature: String,
    pub slot: i64,
    pub block_time: Option<DateTime<Utc>>,
    pub ix_index: i16,
    pub inner_index: Option<i16>,
    /// Position inside an SPL Token `batch` instruction; `None` if not batched (R25, proposed).
    pub batch_index: Option<i16>,
    pub kind: Kind,
    pub mint: String,
    #[serde(with = "amount_string")]
    pub amount: u64,
    pub decimals: Option<i16>,
    pub source: String,
    pub destination: Option<String>,
    pub authority: Option<String>,
}

/// One row of `/stats`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MintKindCount {
    pub mint: String,
    pub kind: Kind,
    pub count: i64,
}

/// True if `s` is base58 and decodes to exactly 32 bytes (a Solana public key).
pub fn is_valid_pubkey(s: &str) -> bool {
    decodes_to(s, 32)
}

/// True if `s` is base58 and decodes to exactly 64 bytes (a Solana signature).
pub fn is_valid_signature(s: &str) -> bool {
    decodes_to(s, 64)
}

/// Base58 decode with a length cap checked first, so oversized input costs nothing (R12).
fn decodes_to(s: &str, bytes: usize) -> bool {
    // ceil(bytes * log(256) / log(58)) characters is the longest encoding of `bytes` bytes.
    let max_chars = bytes * 138 / 100 + 1;
    if s.is_empty() || s.len() > max_chars {
        return false;
    }
    let mut buf = [0u8; 64];
    matches!(bs58::decode(s).onto(&mut buf[..]), Ok(n) if n == bytes)
}

mod amount_string {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(v: &u64, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&v.to_string())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
        let s = String::deserialize(d)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}
