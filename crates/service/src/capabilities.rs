//! Additive deployment capability surface advertised under `GET /health.capabilities`.
//!
//! Existing flat top-level `/health` keys (`offer_checkout`, `shipping_zones`,
//! `pickup_available`, `digital_delivery_available`, `store`, `usdt_payments`,
//! `connectors`, etc.) stay unchanged for older clients. This block carries
//! service-backed parity capability flags in `snake_case`: unimplemented or
//! unconfigured features remain `false` (fail closed), and Solo-only flags are
//! structurally hard-coded `false` outside single-seller mode.

use serde::Serialize;

use crate::config::Config;
use crate::store_seller::{Active, StoreMode};

/// Service-backed parity capability flags advertised under `/health.capabilities`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct ServiceCapabilities {
    pub shipping_thresholds: bool,
    pub promo_codes: bool,
    pub bitcoin_rail_discount: bool,
    pub offer_automation: bool,
    pub seller_private_meta: bool,
    pub max_order_quantity_caps: bool,
    pub solo_store_presentation: bool,
    pub transactional_email: bool,
}

impl ServiceCapabilities {
    /// Resolves the advertised capabilities from boot store mode, active claim
    /// state, and runtime configuration.
    ///
    /// No unimplemented feature is ever advertised as available: every flag
    /// stays `false` until its backing wave lands and its prerequisites are
    /// configured.
    pub fn resolve(store_mode: &StoreMode, active: &Active, config: &Config) -> Self {
        let _ = config;
        Self::default().enforce_store_mode(store_mode, active)
    }

    /// Hard-codes Solo-only capabilities `false` whenever the deployment is in
    /// marketplace mode (or `Active::Off`), even if future configuration asks
    /// to enable them.
    pub const fn enforce_store_mode(mut self, store_mode: &StoreMode, active: &Active) -> Self {
        if !store_mode.is_single_seller() || matches!(active, Active::Off) {
            self.solo_store_presentation = false;
            self.transactional_email = false;
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::ServiceCapabilities;
    use crate::config::Config;
    use crate::store_seller::{Active, StoreMode};

    fn all_enabled() -> ServiceCapabilities {
        ServiceCapabilities {
            shipping_thresholds: true,
            promo_codes: true,
            bitcoin_rail_discount: true,
            offer_automation: true,
            seller_private_meta: true,
            max_order_quantity_caps: true,
            solo_store_presentation: true,
            transactional_email: true,
        }
    }

    #[test]
    fn resolve_advertises_no_unimplemented_capabilities_in_any_mode_or_claim_state() {
        let seller = marketplace_domain::pubky::encode_pubky(&[9; 32]);
        let config = Config::for_tests();
        let cases = [
            (StoreMode::Marketplace, Active::Off),
            (StoreMode::SingleSeller { pinned: None }, Active::Unclaimed),
            (
                StoreMode::SingleSeller { pinned: None },
                Active::Claimed(seller.clone()),
            ),
            (
                StoreMode::SingleSeller {
                    pinned: Some(seller.clone()),
                },
                Active::Claimed(seller),
            ),
        ];

        for (mode, active) in cases {
            assert_eq!(
                ServiceCapabilities::resolve(&mode, &active, &config),
                ServiceCapabilities::default(),
                "unimplemented capabilities must stay false for mode={mode:?} active={active:?}"
            );
        }
    }

    #[test]
    fn enforce_store_mode_clamps_solo_only_flags_in_marketplace_mode() {
        let seller = marketplace_domain::pubky::encode_pubky(&[10; 32]);

        for (mode, active) in [
            (StoreMode::Marketplace, Active::Off),
            (StoreMode::Marketplace, Active::Claimed(seller.clone())),
            (StoreMode::SingleSeller { pinned: None }, Active::Off),
        ] {
            let clamped = all_enabled().enforce_store_mode(&mode, &active);
            assert!(!clamped.solo_store_presentation, "{mode:?} {active:?}");
            assert!(!clamped.transactional_email, "{mode:?} {active:?}");
            assert!(clamped.shipping_thresholds);
            assert!(clamped.promo_codes);
            assert!(clamped.bitcoin_rail_discount);
            assert!(clamped.offer_automation);
            assert!(clamped.seller_private_meta);
            assert!(clamped.max_order_quantity_caps);
        }

        for (mode, active) in [
            (StoreMode::SingleSeller { pinned: None }, Active::Unclaimed),
            (
                StoreMode::SingleSeller { pinned: None },
                Active::Claimed(seller.clone()),
            ),
            (
                StoreMode::SingleSeller {
                    pinned: Some(seller.clone()),
                },
                Active::Claimed(seller),
            ),
        ] {
            assert_eq!(
                all_enabled().enforce_store_mode(&mode, &active),
                all_enabled(),
                "single-seller mode preserves eligible flags: {mode:?} {active:?}"
            );
        }
    }

    #[test]
    fn serializes_exact_snake_case_capability_keys() {
        let value =
            serde_json::to_value(ServiceCapabilities::default()).expect("capabilities serialize");
        assert_eq!(
            value,
            json!({
                "shipping_thresholds": false,
                "promo_codes": false,
                "bitcoin_rail_discount": false,
                "offer_automation": false,
                "seller_private_meta": false,
                "max_order_quantity_caps": false,
                "solo_store_presentation": false,
                "transactional_email": false,
            })
        );
    }
}
