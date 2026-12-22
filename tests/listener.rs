//! R2, R3, R4, R5, R8 (unit), R9 — pure listener logic. R4/R5 use recorded devnet fixtures.

mod common;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use serde_json::{Value, json};
use solana_events_api::config::Commitment;
use solana_events_api::listener::ListenerError;
use solana_events_api::listener::backoff::{backoff_ceiling, backoff_delay};
use solana_events_api::listener::fetch::{
    EnqueueResult, FetchError, MAX_FETCH_ATTEMPTS, RetryDecision, SignatureQueue, retry_decision,
};
use solana_events_api::listener::parser::ParseError;
use solana_events_api::listener::rpc_ws::{parse_subscribe_reply, should_fetch, subscribe_request};
use solana_events_api::stats::{ListenerState, ListenerStats};

const TOKEN: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const SIG: &str = "5h6xBEauJ3PK6SWCZ1PGjBvj8vDdWG3KpwATGy1ARAXFSDwt8GFXM7W5Ncn16wmqokgpiKRLuS83KUxyZyv2sUYv";

fn notification(err: Value, ix_logs: &[&str]) -> Value {
    let mut logs = vec![format!("Program {TOKEN} invoke [1]")];
    logs.extend(ix_logs.iter().map(|l| l.to_string()));
    logs.push(format!("Program {TOKEN} consumed 4645 of 200000 compute units"));
    logs.push(format!("Program {TOKEN} success"));
    json!({
        "jsonrpc": "2.0",
        "method": "logsNotification",
        "params": {
            "result": {
                "context": { "slot": 331245981u64 },
                "value": { "signature": SIG, "err": err, "logs": logs }
            },
            "subscription": 24040
        }
    })
}

// ---------------------------------------------------------------- R2

/// R2: subscribe request matches the configured mentions and commitment
#[test]
fn r2_subscribe_request_matches_the_configured_mentions_and_commitment() {
    assert_eq!(
        subscribe_request(TOKEN, Commitment::Confirmed),
        json!({"jsonrpc":"2.0","id":1,"method":"logsSubscribe",
               "params":[{"mentions":[TOKEN]},{"commitment":"confirmed"}]})
    );
    assert_eq!(
        subscribe_request(TOKEN, Commitment::Finalized)["params"][1]["commitment"],
        "finalized"
    );
    assert_eq!(
        parse_subscribe_reply(&json!({"jsonrpc":"2.0","result":24040,"id":1})),
        Ok(24040)
    );
}

/// R2: subscribe error reply is a SubscribeRejected error
#[test]
fn r2_subscribe_error_reply_is_a_subscribe_rejected_error() {
    let reply = json!({"jsonrpc":"2.0","error":{"code":-32602,"message":"Invalid params"},"id":1});
    assert!(matches!(
        parse_subscribe_reply(&reply),
        Err(ListenerError::SubscribeRejected(_))
    ));
}

// ---------------------------------------------------------------- R3 tests kept under R24 (R3 removed)

/// R3: transfer, transferChecked, burn, burnChecked logs trigger fetch
#[test]
fn r3_transfer_transfer_checked_burn_burn_checked_logs_trigger_fetch() {
    for line in [
        "Program log: Instruction: Transfer",
        "Program log: Instruction: TransferChecked",
        "Program log: Instruction: Burn",
        "Program log: Instruction: BurnChecked",
    ] {
        assert_eq!(
            should_fetch(&notification(Value::Null, &[line])),
            Ok(Some(SIG.to_string())),
            "{line}"
        );
    }
}

/// R3: failed transaction does not trigger fetch
#[test]
fn r3_failed_transaction_does_not_trigger_fetch() {
    let err = json!({"InstructionError":[0,{"Custom":1}]});
    assert_eq!(
        should_fetch(&notification(err, &["Program log: Instruction: Transfer"])),
        Ok(None)
    );
}

/// R3: malformed notification is rejected
#[test]
fn r3_malformed_notification_is_rejected() {
    let mut n = notification(Value::Null, &["Program log: Instruction: Transfer"]);
    n["params"]["result"]["value"]
        .as_object_mut()
        .unwrap()
        .remove("signature");
    assert_eq!(should_fetch(&n), Err(ListenerError::MalformedNotification));
    assert_eq!(
        should_fetch(&json!({"foo": 1})),
        Err(ListenerError::MalformedNotification)
    );
}

// ---------------------------------------------------------------- R8 (unit)

/// R8: backoff ceiling doubles and caps without overflow
#[test]
fn r8_backoff_ceiling_doubles_and_caps_without_overflow() {
    let expected = [500, 1000, 2000, 4000, 8000, 16000, 30000, 30000];
    for (n, want) in expected.iter().enumerate() {
        assert_eq!(backoff_ceiling(500, 30000, n as u32), *want, "attempt {n}");
    }
    assert_eq!(backoff_ceiling(500, 30000, 64), 30000);
    assert_eq!(backoff_ceiling(500, 30000, 1000), 30000);
    assert_eq!(backoff_ceiling(500, 30000, u32::MAX), 30000);
    assert_eq!(backoff_ceiling(u64::MAX / 2, u64::MAX, 10), u64::MAX);
}

/// R8: backoff delay stays within full-jitter bounds
#[test]
fn r8_backoff_delay_stays_within_full_jitter_bounds() {
    let mut saw_low = false;
    let mut saw_high = false;
    for i in 0..10_000u32 {
        let n = i % 10;
        let ceiling = backoff_ceiling(500, 30000, n);
        let d = backoff_delay(500, 30000, n).as_millis() as u64;
        assert!(d <= ceiling, "attempt {n}: {d} > {ceiling}");
        if n == 9 {
            saw_low |= d < ceiling / 4;
            saw_high |= d > ceiling * 3 / 4;
        }
    }
    assert!(saw_low && saw_high, "delays must be jittered across the full range");
}

// ---------------------------------------------------------------- R9

/// R9: retryable errors are retried up to 5 attempts
#[test]
fn r9_retryable_errors_are_retried_up_to_5_attempts() {
    assert_eq!(MAX_FETCH_ATTEMPTS, 5);
    for err in [
        FetchError::TxNotFound,
        FetchError::Http(429),
        FetchError::Http(500),
        FetchError::Http(503),
    ] {
        for attempt in 0..4 {
            assert_eq!(
                retry_decision(attempt, &err),
                RetryDecision::Retry,
                "{err:?} attempt {attempt}"
            );
        }
        assert_eq!(retry_decision(4, &err), RetryDecision::GiveUp, "{err:?} attempt 4");
    }
}

/// R9: non-retryable errors give up immediately
#[test]
fn r9_non_retryable_errors_give_up_immediately() {
    for err in [
        FetchError::Http(400),
        FetchError::Http(404),
        FetchError::Parse(ParseError::BadAmount("-1".into())),
    ] {
        assert_eq!(retry_decision(0, &err), RetryDecision::GiveUp, "{err:?}");
    }
}

/// R9: full queue drops and counts
#[tokio::test]
async fn r9_full_queue_drops_and_counts() {
    let stats = Arc::new(ListenerStats::new(ListenerState::Connecting));
    let (queue, mut rx) = SignatureQueue::new(1, stats.clone());
    assert_eq!(queue.enqueue("a".into()), EnqueueResult::Queued);
    assert_eq!(queue.enqueue("b".into()), EnqueueResult::Dropped);
    assert_eq!(stats.dropped.load(Ordering::Relaxed), 1);
    assert_eq!(rx.recv().await.as_deref(), Some("a"));
    assert_eq!(queue.enqueue("c".into()), EnqueueResult::Queued);
}

// ================================================================ R4 / R5 (recorded devnet fixtures)

use chrono::DateTime;
use solana_events_api::listener::fetch::get_transaction_request;
use solana_events_api::listener::parser::parse_transaction;
use solana_events_api::model::{Kind, NewEvent};

/// Fixture files live in tests/fixtures and are documented in tests/fixtures/README.md.
const F_TOP_INNER: &str = "4gyS2SQ6cxomeCdpxzqtNhMcTK9QCdR95qf2Ro2T3MGqMSmjhbJFKtKFBr5wZbijzTfN2cxn5aKozpfmCsiWCzJ9";
const F_BURN_MIX: &str = "446Xr8KRVNj16iGsD9s59QFChpNqZJiwn8FwpuyswTYNGh9QQJRDgGYTbGazMzi4bstEYyERskRmc2QMt1V9B4M4";
const F_BURN_TRANSFERS: &str =
    "5D3bNVj9ohhhJHb1iWd5SjQ3oeQauTN6sXa5heVhYez7watwNdnfM4SAS23Uj8LM2965eL88iHq55rXKzE7jjZDf";
const F_T22_MIX: &str = "4jE4KU6b8abf9WCMDJAZDFoaGy82CSESQEMgpCU4Vi7Z6W7ZPjPHeGwRUithoBse3LEESwmegoMW1Tbh6NZRsNXu";
const F_T22_ONLY: &str = "3up1uFbtcTsQkpZhBk42U4Lo8nw3mMXUFuyHg69jfv9Zh2sCaawGi5JFc7Q9G8AydFBR4SWaopK2jeopQTNBNQ8v";
const F_MINT_TO: &str = "5yhr8uXc4ZXwdSUnK59Jccvtdryfsm1MeP5JtpXb85GcHKqvciumwbE914XtBZ3uRt2bKviVGkB8qN7FTGHHVQ8G";
const F_MINT_BURN: &str = "2NRYkTY2sdLavm9SFd1HTrgvTSJeZXZkX8KYADdu7eguPKYQe9kKgVqixUe5WZtsgc1QMzqepaCbzZGxSokyNvqC";
const F_FAILED: &str = "5ynCPaKtGW34cC2BB1BFZjE7zcaKkKgh6NiVSuiW74jEf5vnBE8saD8rkqPdpxTctWHwA1vqFWfb7pHNaLrSkYGb";
const F_TC_TOP: &str = "uNvkmuphKdE8bfswj9tYq21LAEdw3t41BB4dQjdGF4NqVn88Mn5wFbWDCp4jJ8gzHTwqw42QcgoceGXMTVBGWP1";
/// Real devnet tx whose inner `burn` was rewritten to `burnChecked` (see fixtures README).
const F_BURN_CHECKED: &str =
    "2NRYkTY2sdLavm9SFd1HTrgvTSJeZXZkX8KYADdu7eguPKYQe9kKgVqixUe5WZtsgc1QMzqepaCbzZGxSokyNvqC.edited-burn-checked";
const F_BATCH: &str = "2YU7qayeZ17k9x8iho5re4d8SPVbAFrgcWRjfKrWFg8hM3Qeg536gd7NrgEerogrkguRh6tKWamihQ3uacWTMAou";

fn fixture(name: &str) -> (String, Value) {
    let path = format!("{}/tests/fixtures/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let v: Value = serde_json::from_str(&std::fs::read_to_string(&path).expect(&path)).unwrap();
    let sig = v["transaction"]["signatures"][0].as_str().unwrap().to_string();
    (sig, v)
}

fn parse(name: &str) -> solana_events_api::listener::parser::ParseOutcome {
    let (sig, v) = fixture(name);
    parse_transaction(&sig, &v).expect("fixture parses")
}

type Key = (i16, Option<i16>, Option<i16>, Kind, u64);

fn keys(events: &[NewEvent]) -> Vec<Key> {
    events
        .iter()
        .map(|e| (e.ix_index, e.inner_index, e.batch_index, e.kind, e.amount))
        .collect()
}

fn ts(secs: i64) -> Option<chrono::DateTime<chrono::Utc>> {
    Some(DateTime::from_timestamp(secs, 0).unwrap())
}

fn burn_checked_expected(sig: &str) -> NewEvent {
    NewEvent {
        signature: sig.into(),
        slot: 535_930_700,
        block_time: ts(1_797_958_562),
        ix_index: 0,
        inner_index: Some(1),
        batch_index: None,
        kind: Kind::Burn,
        mint: "9HfLAVnpcPihY7UZz9dERXHBNFVEP7te8i6LYoXDKRkv".into(),
        amount: 8_500,
        decimals: Some(6),
        source: "HzNk8oAJaJfber9kDaeTwh1nXK2gWNctPc3KkzhdrU8E".into(),
        destination: None,
        authority: Some("GJXims9eJVoi7CWKHF7XfJX6Zc4r9hPnzC9P14JRdFCV".into()),
    }
}

/// R4: single burnChecked yields one exact burn event
#[test]
fn r4_single_burn_checked_yields_one_exact_burn_event() {
    let (sig, v) = fixture(F_BURN_CHECKED);
    let out = parse_transaction(&sig, &v).unwrap();
    assert_eq!(out.events, vec![burn_checked_expected(&sig)]);
}

/// R4: mixed top-level and inner instructions yield all events with correct indexes
#[test]
fn r4_mixed_top_level_and_inner_instructions_yield_all_events_with_correct_indexes() {
    use Kind::*;
    assert_eq!(
        keys(&parse(F_TOP_INNER).events),
        vec![
            (4, None, None, Transfer, 5_000_000),
            (5, Some(1), None, Transfer, 4_807_841)
        ]
    );
    assert_eq!(
        keys(&parse(F_BURN_MIX).events),
        vec![
            (1, Some(0), None, Transfer, 169_290),
            (1, Some(1), None, Transfer, 1_015_740),
            (1, Some(2), None, Transfer, 507_870),
            (2, Some(1), None, Transfer, 169_290),
            (2, Some(2), None, Transfer, 85_081),
            (2, Some(3), None, Burn, 8_508),
        ]
    );
    assert_eq!(
        keys(&parse(F_BURN_TRANSFERS).events),
        vec![
            (0, Some(1), None, Transfer, 7_862_294),
            (0, Some(2), None, Transfer, 609_765_615),
            (0, Some(3), None, Burn, 609_765_615),
            (0, Some(5), None, Transfer, 3_211_360),
            (0, Some(6), None, Transfer, 91),
            (0, Some(8), None, Transfer, 91),
        ]
    );

    // exact field mapping: inner transferChecked and inner burn
    let (sig, _) = fixture(F_BURN_MIX);
    let ev = parse(F_BURN_MIX).events;
    assert_eq!(
        ev[0],
        NewEvent {
            signature: sig.clone(),
            slot: 535_930_715,
            block_time: ts(1_797_958_565),
            ix_index: 1,
            inner_index: Some(0),
            batch_index: None,
            kind: Kind::Transfer,
            mint: "DxoqkVKajF7ee8Wrjo3gKCeFDbZyBCF3armQMWJwXv54".into(),
            amount: 169_290,
            decimals: Some(6),
            source: "6AXMt3AWKJnjLBdoC21iVjgi8vRKzcNcM5aZnFXUSV77".into(),
            destination: Some("5oyfBAE2emQQM5UBeKZWyk9MFfCAePHJbbtizzCmSnt4".into()),
            authority: Some("5QdZVoryNFMQ8AgFZHriKbaRwi6nrTaK4foWTjUagpSr".into()),
        }
    );
    let burn = &ev[5];
    assert_eq!(burn.signature, sig);
    assert_eq!(burn.kind, Kind::Burn);
    assert_eq!(burn.mint, "DXWJkN1qYWn6BHTKW4uPtuEzRVfeCxQJBJdhDSujZ8Cg");
    assert_eq!(
        burn.source, "CeMQiXi2aKmD2DnSMeGu6QC7DkvH8aj7KQNzBtjPrN5h",
        "burn source is info.account"
    );
    assert_eq!(burn.destination, None);
    assert_eq!(
        burn.authority.as_deref(),
        Some("CMv9FF46vqgBRSiPK9xqXnfPQCqm4D1616zfBeSU6sFa")
    );
    assert_eq!(burn.amount, 8_508);
}

/// R4: u64 max amount round-trips
#[test]
fn r4_u64_max_amount_round_trips() {
    let out = parse(&format!("{F_TC_TOP}.edited-u64-max"));
    assert_eq!(out.events.len(), 1);
    assert_eq!(out.events[0].amount, u64::MAX);
    assert_eq!(out.events[0].decimals, Some(6));
}

/// R4: token-2022 and other programs are ignored
#[test]
fn r4_token_2022_and_other_programs_are_ignored() {
    assert!(parse(F_T22_ONLY).events.is_empty());
    let mixed = parse(F_T22_MIX).events;
    assert_eq!(keys(&mixed), vec![(1, Some(0), None, Kind::Transfer, 620_000)]);
    assert_eq!(mixed[0].mint, "HemUQchDVLb4vB4UFGnsGiPdVKuid9xq6xVzmBnPpzZf");
}

/// R4: non transfer/burn spl-token instructions are ignored
#[test]
fn r4_non_transfer_burn_spl_token_instructions_are_ignored() {
    assert!(parse(F_MINT_TO).events.is_empty());
    assert_eq!(
        keys(&parse(F_MINT_BURN).events),
        vec![(0, Some(1), None, Kind::Burn, 8_500)]
    );
}

/// R4: failed transaction yields no events
#[test]
fn r4_failed_transaction_yields_no_events() {
    let out = parse(F_FAILED);
    assert!(out.events.is_empty());
    assert_eq!(out.unresolved_mint, 0);
}

/// R4: malformed amount rejects the transaction
#[test]
fn r4_malformed_amount_rejects_the_transaction() {
    for edit in ["amount-negative", "amount-fraction", "amount-overflow"] {
        let (sig, v) = fixture(&format!("{F_TC_TOP}.edited-{edit}"));
        assert!(
            matches!(parse_transaction(&sig, &v), Err(ParseError::BadAmount(_))),
            "{edit}"
        );
    }
    assert_eq!(parse_transaction(SIG, &Value::Null), Err(ParseError::TxNotFound));
}

/// R5: transfer mint resolved from preTokenBalances
#[test]
fn r5_transfer_mint_resolved_from_pre_token_balances() {
    let ev = parse(F_BURN_TRANSFERS).events;
    let by = |inner: i16| ev.iter().find(|e| e.inner_index == Some(inner)).unwrap();
    assert_eq!(
        (by(1).mint.as_str(), by(1).decimals),
        ("HVzNYtoLzUJ4EtjQUd4Mc1wahZhkS4EiwTnNXd5GTpeu", Some(6))
    );
    assert_eq!(
        (by(2).mint.as_str(), by(2).decimals),
        ("77tkzskqjeZzGwSvzCAhPNBu5UkPR722TFAxnKq4gqBf", Some(9))
    );
    assert_eq!(
        (by(6).mint.as_str(), by(6).decimals),
        ("6Lx7KRw5B6bJGyRAyusb7WjZiAggzURwp5KBaEjrq7rQ", Some(8))
    );
    let top = &parse(F_TOP_INNER).events[0];
    assert_eq!(
        (top.mint.as_str(), top.decimals),
        ("Aj1qyqJRvi7VFdCriNvLiiCvjkLW3pTRgFCKSyGtAbsk", Some(6))
    );
    assert_eq!(top.source, "8AnqSPLDLU5gPpEpKs2zGBRHJYW11M1F2EwAwqYt4XbW");
    assert_eq!(
        top.destination.as_deref(),
        Some("Ah4o3viE7xYUZycfqUTCgYCPfuYDbss4oeSegSGPSs1v")
    );
    assert_eq!(
        top.authority.as_deref(),
        Some("4tvnspM9Af164V6sBLrCB14p4nKUrJeNWTRRDRVUVWHo")
    );
}

/// R5: transfer mint resolved from destination postTokenBalances
#[test]
fn r5_transfer_mint_resolved_from_destination_post_token_balances() {
    let out = parse(&format!("{F_TOP_INNER}.edited-no-source-balance"));
    assert_eq!(out.unresolved_mint, 0);
    let top = &out.events[0];
    assert_eq!((top.ix_index, top.inner_index), (4, None));
    assert_eq!(
        (top.mint.as_str(), top.decimals),
        ("Aj1qyqJRvi7VFdCriNvLiiCvjkLW3pTRgFCKSyGtAbsk", Some(6))
    );
}

/// R5: unresolvable mint is skipped and counted
#[test]
fn r5_unresolvable_mint_is_skipped_and_counted() {
    let out = parse(&format!("{F_TOP_INNER}.edited-no-balances"));
    assert_eq!(out.unresolved_mint, 1);
    assert_eq!(keys(&out.events), vec![(5, Some(1), None, Kind::Transfer, 4_807_841)]);
}

// ================================================================ R24, R25, R26

fn notification_from_fixture(name: &str) -> Value {
    let (sig, v) = fixture(name);
    json!({
        "jsonrpc": "2.0",
        "method": "logsNotification",
        "params": {
            "result": {
                "context": { "slot": v["slot"] },
                "value": { "signature": sig, "err": v["meta"]["err"], "logs": v["meta"]["logMessages"] }
            },
            "subscription": 1
        }
    })
}

/// R24: token program invocation in a successful tx triggers fetch (real devnet logs carry no instruction names)
#[test]
fn r24_token_program_invocation_in_a_successful_tx_triggers_fetch() {
    for f in [F_BURN_MIX, F_TOP_INNER, F_BATCH, F_MINT_BURN] {
        let (sig, _) = fixture(f);
        assert_eq!(should_fetch(&notification_from_fixture(f)), Ok(Some(sig)), "{f}");
    }
}

/// R24: failed tx does not trigger fetch
#[test]
fn r24_failed_tx_does_not_trigger_fetch() {
    assert_eq!(should_fetch(&notification_from_fixture(F_FAILED)), Ok(None));
}

/// R24: tx without a token program invocation does not trigger fetch
#[test]
fn r24_tx_without_a_token_program_invocation_does_not_trigger_fetch() {
    assert_eq!(should_fetch(&notification_from_fixture(F_T22_ONLY)), Ok(None));
    let n = json!({"params":{"result":{"context":{"slot":1},"value":{"signature":SIG,"err":null,"logs":[
        format!("Program log: Program {TOKEN} invoke [1]"),
        format!("Program {TOKEN}X invoke [1]"),
        "Program log: Instruction: Transfer".to_string(),
    ]}}}});
    assert_eq!(should_fetch(&n), Ok(None));
}

/// R25: transfers inside a batch instruction are emitted with batch_index
#[test]
fn r25_transfers_inside_a_batch_instruction_are_emitted_with_batch_index() {
    use Kind::Transfer;
    let out = parse(F_BATCH);
    assert_eq!(
        keys(&out.events),
        vec![
            (0, Some(0), Some(0), Transfer, 1_394_672),
            (0, Some(0), Some(1), Transfer, 21_455_675),
            (1, Some(0), Some(0), Transfer, 12_907_004),
            (1, Some(0), Some(1), Transfer, 737_558),
            (2, Some(0), Some(0), Transfer, 163_541),
            (2, Some(0), Some(1), Transfer, 873_175),
        ]
    );
    let mints: Vec<(&str, Option<i16>)> = out.events.iter().map(|e| (e.mint.as_str(), e.decimals)).collect();
    assert_eq!(
        mints,
        vec![
            ("CYsVGQjQDAk73W1515jKEFRpWHDA9GmqvMA4LYgD8H2", Some(6)),
            ("DEUFuExB28w8ze6w8testxzvn6himDuSFnz935KB8Dsg", Some(9)),
            ("So11111111111111111111111111111111111111112", Some(9)),
            ("CYsVGQjQDAk73W1515jKEFRpWHDA9GmqvMA4LYgD8H2", Some(6)),
            ("5cwGiWVE82aGnLPkGf59zJVDH6HaXytDuuuv4sL8G8LP", Some(6)),
            ("8DiYxwfCi9PireRxqTYYFChDJDd3Z1Db4kjSDxBFMnik", Some(6)),
        ]
    );
}

/// R25: non-batched events have no batch_index
#[test]
fn r25_non_batched_events_have_no_batch_index() {
    assert!(parse(F_BURN_MIX).events.iter().all(|e| e.batch_index.is_none()));
}

/// R26: getTransaction request supports version 1 transactions
#[test]
fn r26_get_transaction_request_supports_version_1_transactions() {
    assert_eq!(
        get_transaction_request(SIG, Commitment::Confirmed),
        json!({"jsonrpc":"2.0","id":1,"method":"getTransaction","params":[SIG,
               {"encoding":"jsonParsed","maxSupportedTransactionVersion":1,"commitment":"confirmed"}]})
    );
}
