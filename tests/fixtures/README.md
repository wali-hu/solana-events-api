# Test fixtures

Every file is a **real Solana devnet `getTransaction` response**: the JSON-RPC `result` field,
recorded on 2026-12-22 with

```json
{"encoding": "jsonParsed", "maxSupportedTransactionVersion": 1, "commitment": "confirmed"}
```

A file is named `<signature>.json`, so anyone can re-fetch it from devnet while it is still in
ledger history. Edited copies are named `<signature>.edited-<what>.json`, and every edit is
listed below. Nothing else in any file was changed.

## Unedited

| Signature (prefix) | Content | Used by |
|---|---|---|
| `446Xr8KR…` | 5 inner `transferChecked` + 1 inner `burn` across two instruction groups | R4, R24 |
| `4gyS2SQ6…` | top-level plain `transfer` (ix 4) + inner `transferChecked` (5/1) | R4, R5, R24 |
| `5D3bNVj9…` | 5 inner plain `transfer` + 1 inner `burn`; mints only via token balances | R4, R5 |
| `4jE4KU6b…` | inner SPL Token `transfer` + inner **Token-2022** `transferChecked` | R4 |
| `3up1uFbt…` | Token-2022 `transferChecked` only (no Tokenkeg invocation) | R4, R24 |
| `5yhr8uXc…` | SPL Token `mintTo` only | R4 |
| `2NRYkTY2…` | inner `mintTo` + inner `burn` | R4, R24 |
| `5ynCPaKt…` | **failed** tx (`InstructionError [5, Custom 6072]`) with a top-level `transfer` | R4, R24 |
| `uNvkmuph…` | top-level `transferChecked` (base for amount edits) | — |
| `2YU7qayeZ…` | v0 tx with 3 SPL Token **`batch`** instructions, 2 nested `transfer`s each | R24, R25 |

## Edited

| File | Edit | Why |
|---|---|---|
| `4gyS2SQ6….edited-no-source-balance.json` | removed the source account `8AnqSPLD…` from `meta.preTokenBalances` and `meta.postTokenBalances` | R5: mint must come from the destination's balance |
| `4gyS2SQ6….edited-no-balances.json` | removed source `8AnqSPLD…` **and** destination `Ah4o3viE…` from both balance lists | R5: unresolvable mint is skipped and counted |
| `uNvkmuph….edited-u64-max.json` | `instructions[1].parsed.info.tokenAmount.amount` = `"18446744073709551615"` | R4: u64::MAX |
| `uNvkmuph….edited-amount-negative.json` | same field = `"-1"` | R4: bad amount |
| `uNvkmuph….edited-amount-fraction.json` | same field = `"1.5"` | R4: bad amount |
| `uNvkmuph….edited-amount-overflow.json` | same field = `"18446744073709551616"` (u64::MAX + 1) | R4: bad amount |
| `2NRYkTY2….edited-burn-checked.json` | `meta.innerInstructions[0].instructions[1]`: `parsed.type` `burn` → `burnChecked`; `info.amount` `"8500"` moved into `info.tokenAmount` = `{amount:"8500", decimals:6, uiAmount:0.0085, uiAmountString:"0.0085"}` (decimals 6 taken from the tx's own token balances for mint `9HfLAVnp…`) | R4: no Tokenkeg `burnChecked` appeared in ~500 scanned devnet blocks on 2026-12-22 |

## Observations from recording (relevant to the spec)

- On devnet the SPL Token program emits **no** `Program log: Instruction: <Name>` lines
  (0 such lines across 26 Tokenkeg invocations in these fixtures). See R24.
- Devnet carries **version 1** transactions. `getBlock`/`getTransaction` with
  `maxSupportedTransactionVersion: 0` fail with `-32015`. See R26.
- SPL Token `batch` instructions nest `transfer`s under `parsed.info.instructions`. See R25.
