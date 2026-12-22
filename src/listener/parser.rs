//! Extract transfer/burn events from a jsonParsed `getTransaction` result (R4, R5, R25).

use std::collections::HashMap;

use chrono::DateTime;
use serde_json::Value;

use crate::model::{Kind, NewEvent};

pub const TOKEN_PROGRAM_ID: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParseError {
    #[error("transaction not found")]
    TxNotFound,
    #[error("bad amount: {0}")]
    BadAmount(String),
    #[error("malformed transaction: {0}")]
    Malformed(String),
}

/// Result of parsing one transaction.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ParseOutcome {
    pub events: Vec<NewEvent>,
    /// Plain `transfer` instructions skipped because their mint could not be resolved (R5).
    pub unresolved_mint: u64,
}

/// (mint, decimals) per token account, from `preTokenBalances` and `postTokenBalances`.
struct Balances {
    pre: HashMap<String, (String, Option<i16>)>,
    post: HashMap<String, (String, Option<i16>)>,
}

impl Balances {
    fn lookup(&self, account: &str) -> Option<&(String, Option<i16>)> {
        self.pre.get(account).or_else(|| self.post.get(account))
    }
}

/// Where an instruction sits in the transaction.
#[derive(Clone, Copy)]
struct Position {
    ix: i16,
    inner: Option<i16>,
    batch: Option<i16>,
}

struct Ctx<'a> {
    signature: &'a str,
    slot: i64,
    block_time: Option<chrono::DateTime<chrono::Utc>>,
    balances: Balances,
    out: ParseOutcome,
}

/// Parse a `getTransaction` (jsonParsed) `result` value for `signature`.
///
/// Every SPL Token (`Tokenkeg…`) `transfer`, `transferChecked`, `burn` and `burnChecked`
/// becomes one event, whether top-level, inner, or nested in a `batch` instruction. Failed
/// transactions yield no events. Any malformed amount rejects the whole transaction.
pub fn parse_transaction(signature: &str, result: &Value) -> Result<ParseOutcome, ParseError> {
    if result.is_null() {
        return Err(ParseError::TxNotFound);
    }
    let meta = result.get("meta").ok_or_else(|| malformed("missing meta"))?;
    if !meta.get("err").is_none_or(Value::is_null) {
        return Ok(ParseOutcome::default());
    }
    let slot = result
        .get("slot")
        .and_then(Value::as_u64)
        .and_then(|s| i64::try_from(s).ok())
        .ok_or_else(|| malformed("missing slot"))?;
    let block_time = result
        .get("blockTime")
        .and_then(Value::as_i64)
        .and_then(|t| DateTime::from_timestamp(t, 0));
    let message = result
        .pointer("/transaction/message")
        .ok_or_else(|| malformed("missing message"))?;
    let keys = account_keys(message)?;

    let mut ctx = Ctx {
        signature,
        slot,
        block_time,
        balances: Balances {
            pre: balances(meta.get("preTokenBalances"), &keys),
            post: balances(meta.get("postTokenBalances"), &keys),
        },
        out: ParseOutcome::default(),
    };

    let top = message
        .get("instructions")
        .and_then(Value::as_array)
        .ok_or_else(|| malformed("missing instructions"))?;
    for (i, ix) in top.iter().enumerate() {
        ctx.instruction(
            ix,
            Position {
                ix: index(i)?,
                inner: None,
                batch: None,
            },
        )?;
    }
    if let Some(groups) = meta.get("innerInstructions").and_then(Value::as_array) {
        for group in groups {
            let ix = group
                .get("index")
                .and_then(Value::as_u64)
                .and_then(|i| i16::try_from(i).ok())
                .ok_or_else(|| malformed("inner group without index"))?;
            let list = group
                .get("instructions")
                .and_then(Value::as_array)
                .ok_or_else(|| malformed("inner group without instructions"))?;
            for (j, inner) in list.iter().enumerate() {
                ctx.instruction(
                    inner,
                    Position {
                        ix,
                        inner: Some(index(j)?),
                        batch: None,
                    },
                )?;
            }
        }
    }

    let mut out = ctx.out;
    out.events.sort_by_key(|e| (e.ix_index, e.inner_index, e.batch_index));
    Ok(out)
}

impl Ctx<'_> {
    fn instruction(&mut self, ix: &Value, pos: Position) -> Result<(), ParseError> {
        if ix.get("programId").and_then(Value::as_str) != Some(TOKEN_PROGRAM_ID) {
            return Ok(());
        }
        let Some(parsed) = ix.get("parsed").filter(|p| p.is_object()) else {
            return Ok(());
        };
        if parsed.get("type").and_then(Value::as_str) == Some("batch") {
            let subs = parsed
                .pointer("/info/instructions")
                .and_then(Value::as_array)
                .ok_or_else(|| malformed("batch without instructions"))?;
            for (b, sub) in subs.iter().enumerate() {
                self.parsed(
                    sub,
                    Position {
                        batch: Some(index(b)?),
                        ..pos
                    },
                )?;
            }
            return Ok(());
        }
        self.parsed(parsed, pos)
    }

    fn parsed(&mut self, parsed: &Value, pos: Position) -> Result<(), ParseError> {
        let kind_str = parsed.get("type").and_then(Value::as_str).unwrap_or_default();
        let info = parsed.get("info").unwrap_or(&Value::Null);
        let authority = str_field(info, "authority").or_else(|| str_field(info, "multisigAuthority"));

        let (kind, mint, amount, decimals, source, destination) = match kind_str {
            "transfer" => {
                let source = req(info, "source")?;
                let destination = req(info, "destination")?;
                let amount = amount(info.get("amount"))?;
                let resolved = self
                    .balances
                    .lookup(&source)
                    .or_else(|| self.balances.lookup(&destination))
                    .cloned();
                let Some((mint, decimals)) = resolved else {
                    self.out.unresolved_mint += 1;
                    return Ok(());
                };
                (Kind::Transfer, mint, amount, decimals, source, Some(destination))
            }
            "transferChecked" => {
                let (amount, decimals) = token_amount(info)?;
                (
                    Kind::Transfer,
                    req(info, "mint")?,
                    amount,
                    decimals,
                    req(info, "source")?,
                    Some(req(info, "destination")?),
                )
            }
            "burn" => {
                let source = req(info, "account")?;
                let decimals = self.balances.lookup(&source).and_then(|(_, d)| *d);
                (
                    Kind::Burn,
                    req(info, "mint")?,
                    amount(info.get("amount"))?,
                    decimals,
                    source,
                    None,
                )
            }
            "burnChecked" => {
                let (amount, decimals) = token_amount(info)?;
                (
                    Kind::Burn,
                    req(info, "mint")?,
                    amount,
                    decimals,
                    req(info, "account")?,
                    None,
                )
            }
            _ => return Ok(()),
        };

        self.out.events.push(NewEvent {
            signature: self.signature.to_string(),
            slot: self.slot,
            block_time: self.block_time,
            ix_index: pos.ix,
            inner_index: pos.inner,
            batch_index: pos.batch,
            kind,
            mint,
            amount,
            decimals,
            source,
            destination,
            authority,
        });
        Ok(())
    }
}

fn malformed(what: &str) -> ParseError {
    ParseError::Malformed(what.to_string())
}

fn index(i: usize) -> Result<i16, ParseError> {
    i16::try_from(i).map_err(|_| malformed("instruction index out of range"))
}

fn str_field(info: &Value, key: &str) -> Option<String> {
    info.get(key).and_then(Value::as_str).map(str::to_string)
}

fn req(info: &Value, key: &str) -> Result<String, ParseError> {
    str_field(info, key).ok_or_else(|| ParseError::Malformed(format!("missing {key}")))
}

/// A u64 amount given as a decimal string of ASCII digits only.
fn amount(v: Option<&Value>) -> Result<u64, ParseError> {
    let s = v
        .and_then(Value::as_str)
        .ok_or_else(|| ParseError::BadAmount(format!("{v:?}")))?;
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ParseError::BadAmount(s.to_string()));
    }
    s.parse::<u64>().map_err(|_| ParseError::BadAmount(s.to_string()))
}

fn token_amount(info: &Value) -> Result<(u64, Option<i16>), ParseError> {
    let ta = info
        .get("tokenAmount")
        .ok_or_else(|| ParseError::BadAmount("missing tokenAmount".into()))?;
    let decimals = ta
        .get("decimals")
        .and_then(Value::as_u64)
        .and_then(|d| i16::try_from(d).ok());
    Ok((amount(ta.get("amount"))?, decimals))
}

/// Account keys as strings; jsonParsed gives objects `{pubkey, ...}`, json gives strings.
fn account_keys(message: &Value) -> Result<Vec<String>, ParseError> {
    let keys = message
        .get("accountKeys")
        .and_then(Value::as_array)
        .ok_or_else(|| malformed("missing accountKeys"))?;
    keys.iter()
        .map(|k| {
            k.as_str()
                .or_else(|| k.get("pubkey").and_then(Value::as_str))
                .map(str::to_string)
                .ok_or_else(|| malformed("bad account key"))
        })
        .collect()
}

fn balances(list: Option<&Value>, keys: &[String]) -> HashMap<String, (String, Option<i16>)> {
    let mut map = HashMap::new();
    for b in list.and_then(Value::as_array).into_iter().flatten() {
        let account = b
            .get("accountIndex")
            .and_then(Value::as_u64)
            .and_then(|i| keys.get(i as usize));
        let mint = b.get("mint").and_then(Value::as_str);
        if let (Some(account), Some(mint)) = (account, mint) {
            let decimals = b
                .pointer("/uiTokenAmount/decimals")
                .and_then(Value::as_u64)
                .and_then(|d| i16::try_from(d).ok());
            map.insert(account.clone(), (mint.to_string(), decimals));
        }
    }
    map
}
