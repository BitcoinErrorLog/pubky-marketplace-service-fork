# Released Paykit attempts

An order carries one set of Paykit pins: the Bitcoin attempt it is bound to. An attempt is released when:

- the activation worker voids the bind;
- a buyer cancels a preparing request; or
- a preparing order's hold expires.

A released invoice can still receive money, for example when an activation committed at Paykit but its response was lost. Every released attempt is recorded in `paykit_superseded_attempts` (migration 0042) and polled by its own reference until it closes.

## States

| State | Meaning | Who acts |
| --- | --- | --- |
| `watching` | No terminal answer yet. | The poller. |
| `closed_unpaid` | No money by 24 h after the attempt's expiry. | Nobody. |
| `late_money` | Confirmed money took the late-money path: the order completed late, entered `manual_review` (`late_settlement`, `refund_required`, or `amount_mismatch`), or was cancelled with `refund_required`. The paid attempt, with its quote, is the order's attempt of record. | The seller, through the existing manual-review resolution, when the payment is in `manual_review`. |
| `needs_review` | Money the order cannot take, or a detection that never confirmed. See `review_reason`. | An operator. |
| `resolved` | An operator recorded the outcome. | Nobody. |

`review_reason` values:

- `payment_settled`: money confirmed on a released attempt after the order's payment was already confirmed, resolved, or under review. The buyer paid twice.
- `other_rail`: money confirmed on a released Bitcoin attempt while another rail owns the payment: the order is bound to PayPal (or, for an order that predates the Stripe removal, Stripe), or the payment is managed by Locks (or any adapter other than `paykit` or `sandbox`). The order and payment are left untouched.
- `detected_unconfirmed`: money was detected on the released attempt (or on an expired Paykit order past its 14-day polling handoff, with `observation.status = expired_detected_unconfirmed`) but did not confirm within the polling window. A row can also be written for a live USDT order at the 7-day finality bound: `observation.status` is `usdt_finality_pending` (the transfer was included but never finalized) or `usdt_finality_reverted` (it was reorganised away and never came back). The order is paid, background polling has stopped, and fulfilment stays blocked (`payment_not_final`). Expected close: check the transfer on Arbitrum. If the settled transfer is verified final on-chain, run `confirm-finality <order_id> <invoice_id> '<finding>'` (which marks `orders.payment_finality = 'final'`, records the mandatory operator note in `paykit_attempt_resolutions`, resolves any open `usdt_finality_*` review row, and unblocks fulfilment and connector order pushes even if Paykit remains unavailable). If the transfer was reorganised away and no money was taken, close with `resolve ... dismissed '<finding>'` (`dismissed` is allowed for this reason, no refund is due) and handle the order with the seller. If the buyer's money must be returned instead, return the funds on-chain and record the refund with `resolve ... refunded '<Arbitrum tx hash>'`; once recorded as `refunded`, neither `confirm-finality` nor a live participant recheck will promote or release the order for fulfilment.
- `upstream_inconsistent`: upstream reported a recovery-required or invalid lifecycle instead of a Bitcoin observation. No settlement is inferred; the order and payment are left untouched.

## Polling cadence

A released attempt is first checked on the next Paykit poll pass. After each check, the interval to the next one doubles, starting from `PAYKIT_POLL_SECONDS` and capped at one hour. An attempt with no detection closes on the first check at least 24 h after its expiry. A detection keeps the attempt watched for up to 7 days. After that the attempt moves to `needs_review` with an `ALERT`, by elapsed time alone: every poll pass sweeps detections older than 7 days, whether or not Paykit answered.

## Alerts

- `ALERT money detected on a released paykit attempt`: a detection was recorded. No action yet.
- `ALERT money confirmed on a released paykit attempt …` (`code=paykit_released_attempt_paid_after_settlement`): a `payment_settled` or `other_rail` entry was created.
- `ALERT money detected on a released paykit attempt never confirmed` (`code=paykit_released_attempt_detected_unconfirmed`).
- `ALERT a USDT payment was included but never finalized (or was reorganised away and never returned) within the polling bound` (`code=usdt_finality_pending_too_long`): the `detected_unconfirmed` row above.
- `ALERT a USDT payment past its finality polling bound could not be held for review` (`code=usdt_finality_escalation_not_recorded`): no review row could be written (the order lacks complete request terms), so nothing is listed and the order is no longer polled. It repeats on every pass until fixed; inspect the order directly.
- `ALERT released paykit attempt has an invalid upstream lifecycle` (`code=paykit_released_attempt_upstream_inconsistent`).

## Operator path

`paykit-attempts-admin` runs against the marketplace database. It needs `DATABASE_URL`, and `PAYKIT_ADMIN_OPERATOR` for resolutions.

```bash
# Everything waiting for review, one JSON object per line: order, invoice,
# seller, buyer, reason, invoice total (`null` when the attempt offered no Bitcoin), frozen observation (txid, observed
# sats, confirmations), and when it was held.
cargo run -p marketplace-service --bin paykit-attempts-admin -- list

# The buyer's extra payment was returned: record the external refund reference.
# For USDT reviews, the reference MUST be a valid nonzero Arbitrum transaction
# hash (`0x` + 64 hex) not recorded on any other order (checked across both
# `orders.external_refund` and `paykit_attempt_resolutions.refund_tx_hash`).
PAYKIT_ADMIN_OPERATOR=<operator> cargo run -p marketplace-service --bin paykit-attempts-admin -- \
  resolve <order_id> <invoice_id> refunded '<refund reference>'

# Optional form when recording a human note alongside the validated USDT hash:
PAYKIT_ADMIN_OPERATOR=<operator> cargo run -p marketplace-service --bin paykit-attempts-admin -- \
  resolve <order_id> <invoice_id> refunded --refund-tx <0x64-hex> '<note>'

# detected_unconfirmed or upstream_inconsistent only: no money was confirmed,
# so no refund is due. Refused for payment_settled, other_rail, and any
# usdt_different_transfer carrying a confirmed, included, finalized, or
# unknown-confirmation alternate USDT transfer (which close only as refunded
# with a valid nonzero Arbitrum transaction hash).
PAYKIT_ADMIN_OPERATOR=<operator> cargo run -p marketplace-service --bin paykit-attempts-admin -- \
  resolve <order_id> <invoice_id> dismissed '<reason>'
# Stale USDT finality verified final on-chain (past the 7-day polling bound):
# promotes orders.payment_finality to `final`, persists the mandatory operator
# note in `paykit_attempt_resolutions`, resolves any open `usdt_finality_*`
# review row, and unblocks fulfilment. Refused if the order was already
# resolved as `refunded`.
PAYKIT_ADMIN_OPERATOR=<operator> cargo run -p marketplace-service --bin paykit-attempts-admin -- \
  confirm-finality <order_id> <invoice_id> '<verification note>'
```

For each entry:

1. Read the persisted evidence. Money reasons carry a frozen observation (`txid`, `observed_sats`) to confirm on-chain against the invoice total; `upstream_inconsistent` carries the exact lifecycle reason instead.
2. `payment_settled` and `other_rail`: the seller holds funds the order cannot take. Ask the seller to return them to the buyer, then record the refund reference. When second-rail funds arrive after a prior USDT finality resolution on the same invoice, the earlier decision and note stay preserved in `paykit_attempt_resolutions` and in `observation.prior_resolution`.
3. `detected_unconfirmed`: for stale USDT finality (`usdt_finality_pending` / `usdt_finality_reverted`), verify the transfer on Arbitrum: use `confirm-finality` when the transfer is final on-chain and fulfilment should proceed, `resolve ... refunded <tx_hash>` when the buyer was refunded (keeping fulfilment blocked), or `resolve ... dismissed <reason>` when no funds were received. For Bitcoin released-attempt detections or `expired_detected_unconfirmed` handoffs, dismiss if the transaction was dropped or replaced, or have the seller refund and resolve as `refunded` with the reference if it confirmed.
4. `upstream_inconsistent`: inspect the persisted lifecycle reason and upstream state. For `usdt_different_transfer` rows where any alternate USDT transfer is confirmed, included, finalized, or has unknown confirmation status, `dismissed` is refused and the operator must refund the alternate transfer on Arbitrum and close via `resolve ... refunded` with the valid nonzero Arbitrum transaction hash. `dismissed` is permitted only when no money was confirmed (for example, a lifecycle inconsistency with no funds or an explicitly 0-confirmation / unincluded alternate transfer).

A resolution is recorded once. Resolving an entry that is not waiting for review fails, and the row is left unchanged. `dismissed` is refused for `payment_settled`, `other_rail`, and any confirmed/included/unknown-confirmation `usdt_different_transfer`, which close only as `refunded`.
