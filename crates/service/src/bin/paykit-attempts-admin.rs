//! Operator commands for released Paykit attempts held for review
//! (runbook: `docs/paykit-released-attempts.md`).
//!
//! ```text
//! paykit-attempts-admin list
//! paykit-attempts-admin resolve <order_id> <invoice_id> refunded <refund reference>
//! paykit-attempts-admin resolve <order_id> <invoice_id> refunded --refund-tx <0x64-hex> <note>
//! paykit-attempts-admin resolve <order_id> <invoice_id> refunded --alternate-tx <0x64-hex> --refund-tx <0x64-hex> <note>
//! paykit-attempts-admin resolve <order_id> <invoice_id> dismissed <reason>
//! paykit-attempts-admin confirm-finality <order_id> <invoice_id> <note>
//! ```
//!
//! `DATABASE_URL` names the database; `PAYKIT_ADMIN_OPERATOR` names the
//! operator recorded on a resolution.

use marketplace_service::paykit_attempts::{
    confirm_usdt_finality, format_cli_resolve_outcome, list_needs_review,
    resolve_needs_review_for_alternates_outcome, AlternateTransferRefund, ReviewOutcome,
};
use uuid::Uuid;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let database_url =
        std::env::var("DATABASE_URL").map_err(|_| anyhow::anyhow!("DATABASE_URL is required"))?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&database_url)
        .await?;
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["list"] => {
            for row in list_needs_review(&pool).await? {
                println!("{}", serde_json::to_string(&row)?);
            }
            Ok(())
        }
        ["resolve", order_id, invoice_id, outcome, note] => {
            let operator = std::env::var("PAYKIT_ADMIN_OPERATOR")
                .map_err(|_| anyhow::anyhow!("PAYKIT_ADMIN_OPERATOR is required"))?;
            let result = resolve_needs_review_for_alternates_outcome(
                &pool,
                order_id.parse::<Uuid>()?,
                invoice_id.parse::<Uuid>()?,
                ReviewOutcome::parse(outcome)?,
                note,
                None,
                &[],
                &operator,
                chrono::Utc::now(),
            )
            .await?;
            println!("{}", format_cli_resolve_outcome(&result)?);
            Ok(())
        }
        ["resolve", order_id, invoice_id, outcome, "--refund-tx", refund_tx, note] => {
            let operator = std::env::var("PAYKIT_ADMIN_OPERATOR")
                .map_err(|_| anyhow::anyhow!("PAYKIT_ADMIN_OPERATOR is required"))?;
            let result = resolve_needs_review_for_alternates_outcome(
                &pool,
                order_id.parse::<Uuid>()?,
                invoice_id.parse::<Uuid>()?,
                ReviewOutcome::parse(outcome)?,
                note,
                Some(refund_tx),
                &[],
                &operator,
                chrono::Utc::now(),
            )
            .await?;
            println!("{}", format_cli_resolve_outcome(&result)?);
            Ok(())
        }
        ["resolve", order_id, invoice_id, outcome, "--alternate-tx", alternate_tx, "--refund-tx", refund_tx, note] =>
        {
            let operator = std::env::var("PAYKIT_ADMIN_OPERATOR")
                .map_err(|_| anyhow::anyhow!("PAYKIT_ADMIN_OPERATOR is required"))?;
            let result = resolve_needs_review_for_alternates_outcome(
                &pool,
                order_id.parse::<Uuid>()?,
                invoice_id.parse::<Uuid>()?,
                ReviewOutcome::parse(outcome)?,
                note,
                None,
                &[AlternateTransferRefund {
                    alternate_txid: (*alternate_tx).to_string(),
                    refund_tx_hash: (*refund_tx).to_string(),
                }],
                &operator,
                chrono::Utc::now(),
            )
            .await?;
            println!("{}", format_cli_resolve_outcome(&result)?);
            Ok(())
        }
        ["confirm-finality", order_id, invoice_id, note] => {
            let operator = std::env::var("PAYKIT_ADMIN_OPERATOR")
                .map_err(|_| anyhow::anyhow!("PAYKIT_ADMIN_OPERATOR is required"))?;
            let confirmed = confirm_usdt_finality(
                &pool,
                order_id.parse::<Uuid>()?,
                invoice_id.parse::<Uuid>()?,
                note,
                &operator,
                chrono::Utc::now(),
            )
            .await?;
            if !confirmed {
                anyhow::bail!(
                    "no confirmed Paykit USDT order with pending or reverted finality matched that order and invoice"
                );
            }
            println!("finality_confirmed");
            Ok(())
        }
        _ => anyhow::bail!(
            "usage: paykit-attempts-admin list | resolve <order_id> <invoice_id> \
             <refunded|dismissed> [--alternate-tx <0x64-hex>] [--refund-tx <0x64-hex>] <note> | \
             confirm-finality <order_id> <invoice_id> <note>"
        ),
    }
}
