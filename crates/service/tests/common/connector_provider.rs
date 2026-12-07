//! A real, in-memory implementation of `ConnectorProvider` for the connector
//! tests, plus the harness around it. Lives in the test crate only: the
//! service ships no fake provider.
//!
//! The "store" is a `TestStore` the tests hold a handle to. It records every
//! call, keeps the orders a push created, and can be scripted to fail the
//! way a real store does: create the order and then time out, time out
//! without creating, throttle, refuse, or reject the credential. A gate lets
//! a test hold a push open mid-flight to interleave a second worker.
//!
//! Two kinds are registered, shaped like the real ones:
//! * the Shopify-kind provider installs through a merchant's own custom app
//!   (launch, then OAuth callback) and signs webhooks with that connection's
//!   app client secret;
//! * the WooCommerce-kind provider sends the merchant to the store with the
//!   pending-connect nonce as `user_id`, is called back with a POST, and
//!   signs webhooks with a per-store secret held in the credential.
//!
//! Wire formats of the fake store:
//! * credential blob: JSON `{"token": ..., "webhook_secret": ...}`;
//! * launch: query `shop`, `hmac` = hex HMAC-SHA256 of `shop=<shop>` under
//!   the connection's app client secret;
//! * webhook headers `x-test-shop`, `x-test-event-id`, `x-test-topic`, and
//!   `x-test-signature` = hex HMAC-SHA256 of the raw body;
//! * callback: query `state` and `code` (`good` completes the connection;
//!   `granted=a,b` narrows the scopes the grant reports), or a JSON body
//!   `{"user_id": <nonce>, "consumer_key": ...}`.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use hmac::{Hmac, Mac};
use marketplace_service::connectors::keys::ConnectorKeys;
use marketplace_service::connectors::provider::*;
use marketplace_service::connectors::{ConnectorRuntime, ConnectorSettings};
use marketplace_service::http::build_router;
use serde_json::{json, Value};
use sha2::Sha256;
use sqlx::PgPool;
use tokio::sync::Notify;
use uuid::Uuid;

use super::{TestActor, TestApp};

pub const TEST_TOKEN: &str = "shpat_test_credential_value_0123456789";
pub const TEST_WEBHOOK_SECRET: &str = "whsec_test_webhook_secret_value";
pub const TEST_CLIENT_ID: &str = "client-id-of-the-merchants-own-app";
pub const TEST_APP_SECRET: &str = "shpss_test_app_client_secret_value";
pub const CONNECTOR_KEY: &str = "5555555555555555555555555555555555555555555555555555555555555555";
pub const CONNECTOR_PREVIOUS_KEY: &str =
    "6666666666666666666666666666666666666666666666666666666666666666";
pub const SHOP: &str = "dezentral.test-store.example";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteOrder {
    pub id: String,
    pub pubky_order_id: Uuid,
    pub line_count: usize,
    pub total_minor: i64,
    pub payment_method: String,
    pub cancelled: bool,
    pub refunds: Vec<String>,
    /// The order's currency, as the push named it.
    pub currency: String,
    /// What the store shows refunded, in total, in minor units.
    pub refunded_minor: i64,
}

#[derive(Debug, Clone)]
pub enum PushScript {
    CreateThenUnknown,
    UnknownWithoutCreate,
    RateLimited(Option<Duration>),
    Rejected(&'static str),
    Unauthorized,
}

#[derive(Debug, Clone)]
pub enum CatalogFault {
    Unknown,
    Rejected(&'static str),
    Unauthorized,
    RateLimited(Option<Duration>),
    Hang,
}

#[derive(Debug, Clone)]
pub enum FetchProductFault {
    RateLimited,
    Unknown,
    Invalid,
}

#[derive(Default)]
pub struct Gate {
    pub entered: Notify,
    pub release: Notify,
}

#[derive(Default)]
pub struct TestStore {
    pub orders: Mutex<Vec<RemoteOrder>>,
    pub push_calls: AtomicUsize,
    pub find_calls: AtomicUsize,
    pub cancel_calls: AtomicUsize,
    pub refund_calls: AtomicUsize,
    pub catalog_calls: AtomicUsize,
    pub fetch_product_calls: AtomicUsize,
    pub fetch_product_called_ids: Mutex<Vec<String>>,
    pub disconnect_calls: AtomicUsize,
    pub script: Mutex<VecDeque<PushScript>>,
    pub gate: Mutex<Option<Arc<Gate>>>,
    /// Holds `find_pushed_order` open for one call.
    pub find_gate: Mutex<Option<Arc<Gate>>>,
    /// Holds `record_refund` open, like `gate` does for `push_order`: a slow
    /// store.
    pub refund_gate: Mutex<Option<Arc<Gate>>>,
    /// Holds `resolve_inventory` open for one call.
    pub inventory_gate: Mutex<Option<Arc<Gate>>>,
    /// Holds `list_catalog` open for one call when `page_index` matches (or any page if `None`).
    pub catalog_gate: Mutex<Option<(Option<usize>, Arc<Gate>)>>,
    /// Holds `fetch_product` open for one call.
    pub fetch_product_gate: Mutex<Option<Arc<Gate>>>,
    pub inventory_results: Mutex<VecDeque<Result<Option<ResolvedStock>, ProviderError>>>,
    pub push_delay: Mutex<Duration>,
    pub catalog: Mutex<Vec<CatalogProduct>>,
    pub catalog_fault_at_page: Mutex<Option<(usize, CatalogFault)>>,
    pub fetch_product_fault: Mutex<Option<FetchProductFault>>,
    pub fetch_product_fault_for_id: Mutex<std::collections::HashMap<String, FetchProductFault>>,
    pub fetch_product_rejected_ids: Mutex<Vec<String>>,
    pub refunded_total_gate: Mutex<Option<Arc<Gate>>>,
    pub reject_credentials: AtomicBool,
    pub cancel_unknown_once: AtomicBool,
    /// The next cancel is rate limited with this `retry_after`.
    pub cancel_rate_limited_once: Mutex<Option<Duration>>,
    pub last_order_push: Mutex<Option<OrderPush>>,
    pub last_refund: Mutex<Option<RefundRecord>>,
    /// The amount of every refund the store was asked to record, in order.
    pub refund_amounts: Mutex<Vec<i64>>,
    /// The client id of the app the last provider call carried.
    pub last_app: Mutex<Option<String>>,
    pub webhook_registrations: Mutex<Vec<String>>,
    pub fail_webhook_registration: AtomicBool,
}

impl TestStore {
    pub fn remote_orders(&self) -> Vec<RemoteOrder> {
        self.orders.lock().expect("orders lock").clone()
    }

    pub fn pushes(&self) -> usize {
        self.push_calls.load(Ordering::SeqCst)
    }

    pub fn script(&self, step: PushScript) {
        self.script.lock().expect("script lock").push_back(step);
    }

    pub fn open_gate(&self) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        *self.gate.lock().expect("gate lock") = Some(gate.clone());
        gate
    }

    pub fn open_find_gate(&self) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        *self.find_gate.lock().expect("find gate lock") = Some(gate.clone());
        gate
    }

    pub fn open_refund_gate(&self) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        *self.refund_gate.lock().expect("refund gate lock") = Some(gate.clone());
        gate
    }

    pub fn open_inventory_gate(&self) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        *self.inventory_gate.lock().expect("inventory gate lock") = Some(gate.clone());
        gate
    }

    pub fn open_catalog_gate(&self, at_page: Option<usize>) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        *self.catalog_gate.lock().expect("catalog gate lock") = Some((at_page, gate.clone()));
        gate
    }

    pub fn open_fetch_product_gate(&self) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        *self
            .fetch_product_gate
            .lock()
            .expect("fetch_product gate lock") = Some(gate.clone());
        gate
    }

    pub fn open_refunded_total_gate(&self) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        *self
            .refunded_total_gate
            .lock()
            .expect("refunded_total gate lock") = Some(gate.clone());
        gate
    }

    /// An order that exists in the store as if an earlier, unacknowledged
    /// push had created it. Its payment covers any refund (`i64::MAX / 2`
    /// minor units, in USD).
    pub fn plant_order(&self, pubky_order_id: Uuid, external_id: &str) {
        self.plant_order_paid(pubky_order_id, external_id, i64::MAX / 2, "USD");
    }

    /// [`Self::plant_order`] with the payment the store order holds.
    pub fn plant_order_paid(
        &self,
        pubky_order_id: Uuid,
        external_id: &str,
        paid_minor: i64,
        currency: &str,
    ) {
        self.orders.lock().expect("orders lock").push(RemoteOrder {
            id: external_id.to_string(),
            pubky_order_id,
            line_count: 1,
            total_minor: paid_minor,
            payment_method: "planted".to_string(),
            cancelled: false,
            refunds: Vec::new(),
            currency: currency.to_string(),
            refunded_minor: 0,
        });
    }

    /// A refund the merchant made in the store itself.
    pub fn refund_in_store(&self, external_id: &str, amount_minor: i64) {
        let mut orders = self.orders.lock().expect("orders lock");
        let remote = orders
            .iter_mut()
            .find(|remote| remote.id == external_id)
            .expect("a store order to refund");
        remote.refunded_minor += amount_minor;
    }

    pub fn set_catalog(&self, products: Vec<CatalogProduct>) {
        *self.catalog.lock().expect("catalog lock") = products;
    }

    fn create(&self, order: &OrderPush) -> ExternalOrder {
        let mut orders = self.orders.lock().expect("orders lock");
        let id = format!("ext-{}", orders.len() + 1);
        orders.push(RemoteOrder {
            id: id.clone(),
            pubky_order_id: order.pubky_order_id,
            line_count: order.lines.len(),
            total_minor: order.total_minor,
            payment_method: order.payment_method.clone(),
            cancelled: false,
            refunds: Vec::new(),
            currency: order.currency.to_uppercase(),
            refunded_minor: 0,
        });
        ExternalOrder { id }
    }
}

pub struct TestProvider {
    kind: ProviderKind,
    pub store: Arc<TestStore>,
}

impl TestProvider {
    pub fn new(kind: ProviderKind) -> Self {
        Self {
            kind,
            store: Arc::new(TestStore::default()),
        }
    }
}

#[derive(serde::Deserialize)]
struct Blob {
    token: String,
    webhook_secret: String,
}

fn blob(connection: &ConnectionContext) -> Result<Blob, ProviderError> {
    serde_json::from_slice(connection.credentials.expose())
        .map_err(|_| ProviderError::Invalid("unreadable credential".into()))
}

pub fn sign(secret: &str, body: &[u8]) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("hmac accepts any key length");
    mac.update(body);
    hex::encode(mac.finalize().into_bytes())
}

pub fn launch_query(shop: &str, secret: &str) -> String {
    format!(
        "shop={shop}&hmac={}",
        sign(secret, format!("shop={shop}").as_bytes())
    )
}

fn verify_signature(secret: &[u8], body: &[u8], presented: &[u8]) -> Result<(), ProviderError> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("hmac accepts any key length");
    mac.update(body);
    mac.verify_slice(presented)
        .map_err(|_| ProviderError::Invalid("bad signature".into()))
}

#[async_trait]
impl ConnectorProvider for TestProvider {
    fn kind(&self) -> ProviderKind {
        self.kind
    }

    fn normalize_shop(&self, raw: &str) -> Result<String, ProviderError> {
        let shop = raw.trim().to_ascii_lowercase();
        let valid = (3..=100).contains(&shop.len())
            && shop
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'));
        if valid {
            Ok(shop)
        } else {
            Err(ProviderError::Invalid("not a valid shop".into()))
        }
    }

    fn app_kind(&self) -> AppKind {
        match self.kind {
            ProviderKind::Shopify => AppKind::Custom,
            ProviderKind::Woocommerce => AppKind::None,
        }
    }

    fn required_scopes(&self) -> Vec<String> {
        match self.kind {
            ProviderKind::Shopify => vec!["read_products".into(), "write_orders".into()],
            ProviderKind::Woocommerce => vec!["read_write".into()],
        }
    }

    async fn connect(&self, request: &ConnectRequest) -> Result<ConnectStart, ProviderError> {
        Ok(ConnectStart {
            authorize_url: (self.kind == ProviderKind::Woocommerce).then(|| {
                format!(
                    "https://{}/wc-auth/v1/authorize?user_id={}&callback_url={}",
                    request.shop, request.state, request.callback_url
                )
            }),
        })
    }

    fn verify_launch(
        &self,
        app: &AppContext,
        launch: &CallbackParams,
    ) -> Result<String, ProviderError> {
        let shop = launch
            .query
            .get("shop")
            .ok_or_else(|| ProviderError::Invalid("no shop".into()))?;
        let presented = launch
            .query
            .get("hmac")
            .and_then(|value| hex::decode(value).ok())
            .ok_or_else(|| ProviderError::Invalid("no hmac".into()))?;
        verify_signature(
            app.client_secret.expose(),
            format!("shop={shop}").as_bytes(),
            &presented,
        )?;
        self.normalize_shop(shop)
    }

    fn authorize_url(&self, request: &AuthorizeRequest) -> Result<String, ProviderError> {
        *self.store.last_app.lock().expect("app lock") = Some(request.app.client_id.clone());
        Ok(format!(
            "https://{}/admin/oauth/authorize?client_id={}&state={}&redirect_uri={}",
            request.shop, request.app.client_id, request.state, request.callback_url
        ))
    }

    fn callback_state(&self, callback: &CallbackParams) -> Result<String, ProviderError> {
        if let Some(state) = callback.query.get("state") {
            return Ok(state.clone());
        }
        serde_json::from_slice::<Value>(&callback.body)
            .ok()
            .and_then(|body| {
                body.get("user_id")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .ok_or_else(|| ProviderError::Invalid("no state".into()))
    }

    async fn complete_connect(
        &self,
        request: &CompleteRequest,
    ) -> Result<ConnectCompleted, ProviderError> {
        let by_code = request.callback.query.get("code").map(String::as_str) == Some("good");
        let by_keys = serde_json::from_slice::<Value>(&request.callback.body)
            .ok()
            .is_some_and(|body| body.get("consumer_key").is_some());
        if !by_code && !by_keys {
            return Err(ProviderError::Rejected {
                code: "bad_code".into(),
                message: "the code was refused".into(),
            });
        }
        *self.store.last_app.lock().expect("app lock") =
            request.app.as_ref().map(|app| app.client_id.clone());
        let scopes = match request.callback.query.get("granted") {
            Some(granted) => granted
                .split(',')
                .filter(|scope| !scope.is_empty())
                .map(str::to_string)
                .collect(),
            None => self.required_scopes(),
        };
        Ok(ConnectCompleted {
            credentials: CredentialSecret::new(
                serde_json::to_vec(&json!({
                    "token": TEST_TOKEN,
                    "webhook_secret": TEST_WEBHOOK_SECRET,
                }))
                .expect("blob serializes"),
            ),
            scopes,
        })
    }

    async fn register_webhooks(
        &self,
        connection: &ConnectionContext,
        webhook_url: &str,
    ) -> Result<(), ProviderError> {
        blob(connection)?;
        if self.store.fail_webhook_registration.load(Ordering::SeqCst) {
            return Err(ProviderError::Unknown("registration timed out".into()));
        }
        self.store
            .webhook_registrations
            .lock()
            .expect("registrations lock")
            .push(webhook_url.to_string());
        Ok(())
    }

    async fn disconnect(&self, _connection: &ConnectionContext) -> Result<(), ProviderError> {
        self.store.disconnect_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn list_catalog(
        &self,
        connection: &ConnectionContext,
        page: Option<&str>,
    ) -> Result<CatalogPage, ProviderError> {
        self.store.catalog_calls.fetch_add(1, Ordering::SeqCst);
        blob(connection)?;
        if self.store.reject_credentials.load(Ordering::SeqCst) {
            return Err(ProviderError::Unauthorized);
        }
        let index: usize = match page {
            None => 0,
            Some(token) => token
                .parse()
                .map_err(|_| ProviderError::Invalid("invalid page".into()))?,
        };
        let gate = {
            let mut slot = self.store.catalog_gate.lock().expect("catalog gate lock");
            match slot.as_ref() {
                Some((None, _)) => slot.take().map(|(_, gate)| gate),
                Some((Some(target), _)) if *target == index => slot.take().map(|(_, gate)| gate),
                _ => None,
            }
        };
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        let catalog_fault = self
            .store
            .catalog_fault_at_page
            .lock()
            .expect("catalog fault lock")
            .clone();
        if let Some((fault_page, fault)) = catalog_fault {
            if index == fault_page {
                if matches!(fault, CatalogFault::Hang) {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                return Err(match fault {
                    CatalogFault::Unknown => ProviderError::Unknown("store 503".into()),
                    CatalogFault::Rejected(code) => ProviderError::Rejected {
                        code: code.into(),
                        message: "rejected cursor".into(),
                    },
                    CatalogFault::Unauthorized => ProviderError::Unauthorized,
                    CatalogFault::RateLimited(retry_after) => {
                        ProviderError::RateLimited { retry_after }
                    }
                    CatalogFault::Hang => ProviderError::Unknown("timed out".into()),
                });
            }
        }
        let products = self.store.catalog.lock().expect("catalog lock").clone();
        let next_page = (index + 1 < products.len()).then(|| (index + 1).to_string());
        Ok(CatalogPage {
            products: products.get(index).cloned().into_iter().collect(),
            next_page,
        })
    }

    async fn fetch_product(
        &self,
        connection: &ConnectionContext,
        provider_product_id: &str,
    ) -> Result<Option<CatalogProduct>, ProviderError> {
        self.store
            .fetch_product_calls
            .fetch_add(1, Ordering::SeqCst);
        self.store
            .fetch_product_called_ids
            .lock()
            .expect("fetch_product_called_ids lock")
            .push(provider_product_id.to_string());
        blob(connection)?;
        let gate = self
            .store
            .fetch_product_gate
            .lock()
            .expect("fetch_product gate lock")
            .take();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        if self.store.reject_credentials.load(Ordering::SeqCst) {
            return Err(ProviderError::Unauthorized);
        }
        let fault = self
            .store
            .fetch_product_fault_for_id
            .lock()
            .expect("fetch fault map lock")
            .get(provider_product_id)
            .cloned()
            .or_else(|| {
                self.store
                    .fetch_product_fault
                    .lock()
                    .expect("fetch fault lock")
                    .clone()
            });
        if let Some(fault) = fault {
            return Err(match fault {
                FetchProductFault::RateLimited => ProviderError::RateLimited {
                    retry_after: Some(Duration::from_secs(30)),
                },
                FetchProductFault::Unknown => ProviderError::Unknown("store 503".into()),
                FetchProductFault::Invalid => {
                    ProviderError::Invalid("provider lacks single-product read".into())
                }
            });
        }
        if self
            .store
            .fetch_product_rejected_ids
            .lock()
            .expect("rejected ids lock")
            .iter()
            .any(|id| id == provider_product_id)
        {
            return Err(ProviderError::Rejected {
                code: "invalid_product_id".into(),
                message: format!("invalid product id {provider_product_id}"),
            });
        }
        let products = self.store.catalog.lock().expect("catalog lock");
        Ok(products
            .iter()
            .find(|product| product.provider_product_id == provider_product_id)
            .cloned())
    }

    async fn push_order(
        &self,
        connection: &ConnectionContext,
        order: &OrderPush,
    ) -> Result<ExternalOrder, ProviderError> {
        self.store.push_calls.fetch_add(1, Ordering::SeqCst);
        *self.store.last_order_push.lock().expect("push lock") = Some(order.clone());
        *self.store.last_app.lock().expect("app lock") =
            connection.app.as_ref().map(|app| app.client_id.clone());
        blob(connection)?;
        let gate = self.store.gate.lock().expect("gate lock").clone();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        let delay = *self.store.push_delay.lock().expect("delay lock");
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let step = self.store.script.lock().expect("script lock").pop_front();
        match step {
            None => Ok(self.store.create(order)),
            Some(PushScript::CreateThenUnknown) => {
                self.store.create(order);
                Err(ProviderError::Unknown(
                    "connection reset after write".into(),
                ))
            }
            Some(PushScript::UnknownWithoutCreate) => {
                Err(ProviderError::Unknown("connection refused".into()))
            }
            Some(PushScript::RateLimited(retry_after)) => {
                Err(ProviderError::RateLimited { retry_after })
            }
            Some(PushScript::Rejected(code)) => Err(ProviderError::Rejected {
                code: code.into(),
                message: "the store refused the order".into(),
            }),
            Some(PushScript::Unauthorized) => Err(ProviderError::Unauthorized),
        }
    }

    async fn find_pushed_order(
        &self,
        connection: &ConnectionContext,
        pubky_order_id: Uuid,
    ) -> Result<Option<ExternalOrder>, ProviderError> {
        self.store.find_calls.fetch_add(1, Ordering::SeqCst);
        blob(connection)?;
        let gate = self.store.find_gate.lock().expect("find gate lock").take();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        Ok(self
            .store
            .orders
            .lock()
            .expect("orders lock")
            .iter()
            .find(|order| order.pubky_order_id == pubky_order_id)
            .map(|order| ExternalOrder {
                id: order.id.clone(),
            }))
    }

    async fn resolve_inventory(
        &self,
        connection: &ConnectionContext,
        _inventory_item_id: &str,
    ) -> Result<Option<ResolvedStock>, ProviderError> {
        blob(connection)?;
        let result = self
            .store
            .inventory_results
            .lock()
            .expect("inventory results lock")
            .pop_front()
            .unwrap_or(Ok(None));
        let gate = self
            .store
            .inventory_gate
            .lock()
            .expect("inventory gate lock")
            .take();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        result
    }

    async fn cancel_order(
        &self,
        connection: &ConnectionContext,
        order: &ExternalOrder,
        _cancel: &CancelOrder,
    ) -> Result<(), ProviderError> {
        self.store.cancel_calls.fetch_add(1, Ordering::SeqCst);
        blob(connection)?;
        if self.store.cancel_unknown_once.swap(false, Ordering::SeqCst) {
            return Err(ProviderError::Unknown("timeout".into()));
        }
        let rate_limited = self
            .store
            .cancel_rate_limited_once
            .lock()
            .expect("cancel rate limit lock")
            .take();
        if let Some(retry_after) = rate_limited {
            return Err(ProviderError::RateLimited {
                retry_after: Some(retry_after),
            });
        }
        let mut orders = self.store.orders.lock().expect("orders lock");
        if let Some(remote) = orders.iter_mut().find(|remote| remote.id == order.id) {
            remote.cancelled = true;
        }
        Ok(())
    }

    async fn record_refund(
        &self,
        connection: &ConnectionContext,
        order: &ExternalOrder,
        refund: &RefundRecord,
    ) -> Result<(), ProviderError> {
        self.store.refund_calls.fetch_add(1, Ordering::SeqCst);
        blob(connection)?;
        let gate = self.store.refund_gate.lock().expect("refund gate").clone();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        *self.store.last_refund.lock().expect("refund lock") = Some(refund.clone());
        self.store
            .refund_amounts
            .lock()
            .expect("refund amounts")
            .push(refund.amount_minor);
        let mut orders = self.store.orders.lock().expect("orders lock");
        if let Some(remote) = orders.iter_mut().find(|remote| remote.id == order.id) {
            if !remote.refunds.contains(&refund.refund_id) {
                remote.refunds.push(refund.refund_id.clone());
                remote.refunded_minor += refund.amount_minor;
            }
        }
        Ok(())
    }

    async fn refunded_total(
        &self,
        connection: &ConnectionContext,
        order: &ExternalOrder,
    ) -> Result<StoreRefundTotals, ProviderError> {
        blob(connection)?;
        let gate = self
            .store
            .refunded_total_gate
            .lock()
            .expect("refunded_total gate lock")
            .take();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        let orders = self.store.orders.lock().expect("orders lock");
        let remote = orders
            .iter()
            .find(|remote| remote.id == order.id)
            .ok_or_else(|| ProviderError::Rejected {
                code: "order_not_found".into(),
                message: "The store has no such order.".into(),
            })?;
        Ok(StoreRefundTotals {
            currency: remote.currency.clone(),
            paid_minor: remote.total_minor,
            refunded_minor: remote.refunded_minor,
        })
    }

    fn webhook_shop(
        &self,
        headers: &WebhookHeaders,
        _body: &[u8],
    ) -> Result<String, ProviderError> {
        headers
            .get("x-test-shop")
            .map(str::to_string)
            .ok_or_else(|| ProviderError::Invalid("no shop header".into()))
    }

    fn verify_webhook(
        &self,
        context: &WebhookContext,
        body: &[u8],
        headers: &WebhookHeaders,
    ) -> Result<VerifiedWebhook, ProviderError> {
        let secret: Vec<u8> = match (&context.app, &context.connection) {
            (Some(app), _) => app.client_secret.expose().to_vec(),
            (None, Some(connection)) => blob(connection)?.webhook_secret.into_bytes(),
            (None, None) => return Err(ProviderError::Invalid("nothing to verify with".into())),
        };
        let presented = headers
            .get("x-test-signature")
            .and_then(|value| hex::decode(value).ok())
            .ok_or_else(|| ProviderError::Invalid("no signature".into()))?;
        verify_signature(&secret, body, &presented)?;
        Ok(VerifiedWebhook {
            event_id: headers
                .get("x-test-event-id")
                .ok_or_else(|| ProviderError::Invalid("no event id".into()))?
                .to_string(),
            topic: headers.get("x-test-topic").unwrap_or("unknown").to_string(),
            shared_event_id: None,
        })
    }

    fn parse_inbound(
        &self,
        _webhook: &VerifiedWebhook,
        body: &[u8],
    ) -> Result<InboundEvent, ProviderError> {
        let value: Value =
            serde_json::from_slice(body).map_err(|_| ProviderError::Invalid("not json".into()))?;
        let text = |name: &str| {
            value
                .get(name)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        let order = || OrderRef {
            external_order_id: text("order"),
            pubky_order_id: None,
        };
        Ok(match text("type").as_str() {
            "stock" => InboundEvent::StockLevel {
                provider_product_id: text("product"),
                provider_variant_id: text("variant"),
                available: value.get("available").and_then(Value::as_i64).unwrap_or(0),
            },
            "inventory_changed" => InboundEvent::InventoryChanged {
                inventory_item_id: text("item_id"),
            },
            "made_to_order" => InboundEvent::MadeToOrder {
                provider_product_id: text("product"),
                provider_variant_id: text("variant"),
            },
            "fulfillment" => InboundEvent::Fulfillment {
                order: order(),
                carrier: text("carrier"),
                tracking_number: text("tracking"),
            },
            "cancelled" => InboundEvent::OrderCancelled {
                order: order(),
                reason: None,
            },
            "refund" => InboundEvent::Refund {
                order: order(),
                amount_minor: value.get("amount_minor").and_then(Value::as_i64),
                currency: None,
            },
            "uninstalled" => InboundEvent::AppUninstalled,
            "data_request" => InboundEvent::Compliance {
                topic: ComplianceTopic::CustomerDataRequest,
            },
            "customer_redact" => InboundEvent::Compliance {
                topic: ComplianceTopic::CustomerRedact,
            },
            "shop_redact" => InboundEvent::Compliance {
                topic: ComplianceTopic::ShopRedact,
            },
            other => InboundEvent::Ignored {
                reason: format!("topic {other}"),
            },
        })
    }
}

// === Harness =================================================================

pub fn test_keys() -> Arc<ConnectorKeys> {
    Arc::new(ConnectorKeys::from_hex(CONNECTOR_KEY, None).expect("test connector keys"))
}

pub fn test_settings() -> ConnectorSettings {
    let mut settings = ConnectorSettings::new("https://service.test").expect("settings");
    settings.provider_timeout = Duration::from_secs(2);
    settings.lease = Duration::from_secs(60);
    settings.backoff_base = Duration::from_secs(10);
    settings.backoff_max = Duration::from_secs(600);
    settings.max_attempts = 5;
    settings
}

pub struct Stores {
    pub shopify: Arc<TestStore>,
    pub woocommerce: Arc<TestStore>,
}

/// The app with connectors enabled and a Shopify-kind test provider (and a
/// WooCommerce-kind one). No app is configured in the environment: a
/// Shopify connection brings its own client id and secret.
pub async fn connector_app(pool: PgPool) -> (TestApp, Arc<TestStore>) {
    connector_app_with(pool, test_keys(), test_settings()).await
}

pub async fn connector_app_with(
    pool: PgPool,
    keys: Arc<ConnectorKeys>,
    settings: ConnectorSettings,
) -> (TestApp, Arc<TestStore>) {
    let (app, stores) = connector_app_full(pool, keys, settings).await;
    (app, stores.shopify)
}

/// Both provider kinds registered.
pub async fn connector_app_full(
    pool: PgPool,
    keys: Arc<ConnectorKeys>,
    settings: ConnectorSettings,
) -> (TestApp, Stores) {
    with_connectors(super::test_app(pool).await, keys, settings)
}

/// Connectors, with both provider kinds registered, on an app built
/// elsewhere (for one with payment rails configured, for instance).
pub fn with_connectors(
    base: TestApp,
    keys: Arc<ConnectorKeys>,
    settings: ConnectorSettings,
) -> (TestApp, Stores) {
    let shopify = Arc::new(TestProvider::new(ProviderKind::Shopify));
    let woocommerce = Arc::new(TestProvider::new(ProviderKind::Woocommerce));
    let stores = Stores {
        shopify: shopify.store.clone(),
        woocommerce: woocommerce.store.clone(),
    };
    let runtime = Arc::new(ConnectorRuntime::new(
        keys,
        ProviderRegistry::new().with(shopify).with(woocommerce),
        settings,
    ));
    let state = base.state.clone().with_connectors(Some(runtime));
    (rebuild(base, state), stores)
}

/// Whether the connector's event cursor has reached the newest event.
async fn feed_caught_up(pool: &PgPool) -> bool {
    sqlx::query_scalar(
        "SELECT COALESCE((SELECT sequence FROM connector_event_cursor WHERE name = 'events'), 0) \
         >= COALESCE((SELECT MAX(sequence) FROM events), 0)",
    )
    .fetch_one(pool)
    .await
    .expect("cursor position")
}

/// A worker pass after waiting for the event feed to settle.
///
/// The consumer reads only events whose writing transaction is older than
/// every transaction still open anywhere in the Postgres cluster (it must not
/// pass an event a slower transaction could still commit before), so a
/// background transaction (such as autovacuum or another test database) that
/// is open for a few milliseconds defers an event to the next pass. Waiting
/// for `settled_consume` first ensures every written event is consumed before
/// running exactly one `worker::run_pass` (so push/action drive counts and
/// scripted faults execute once).
pub async fn settled_pass(app: &TestApp) {
    settled_consume(app).await;
    marketplace_service::connectors::worker::run_pass(&app.state)
        .await
        .expect("pass");
}

/// [`settled_pass`] for the event consumer alone.
pub async fn settled_consume(app: &TestApp) {
    for _ in 0..500 {
        marketplace_service::connectors::worker::consume_events(&app.state)
            .await
            .expect("consume");
        if feed_caught_up(&app.pool).await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the connector's event cursor never caught up with the feed");
}

pub fn rebuild(base: TestApp, state: marketplace_service::AppState) -> TestApp {
    TestApp {
        router: build_router(state.clone()).layer(axum::extract::connect_info::MockConnectInfo(
            "127.0.0.1:41000"
                .parse::<std::net::SocketAddr>()
                .expect("test peer address"),
        )),
        pool: base.pool,
        clock: base.clock,
        state,
    }
}

pub async fn raw(
    router: axum::Router,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> (axum::http::StatusCode, axum::http::HeaderMap, Vec<u8>) {
    use http_body_util::BodyExt;
    use tower::util::ServiceExt;
    let mut request = axum::http::Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = router
        .oneshot(
            request
                .body(axum::body::Body::from(body))
                .expect("request builds"),
        )
        .await
        .expect("request executes");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body collects")
        .to_bytes()
        .to_vec();
    (status, headers, bytes)
}

pub fn as_json(bytes: &[u8]) -> Value {
    if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(bytes).expect("body is JSON")
    }
}

pub async fn api(
    app: &TestApp,
    method: &str,
    uri: &str,
    token: Option<&str>,
    body: &Value,
) -> (axum::http::StatusCode, Value) {
    super::send(app.router.clone(), method, uri, token, body).await
}

pub fn query_param(url: &str, name: &str) -> String {
    url::Url::parse(url)
        .expect("url parses")
        .query_pairs()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
        .unwrap_or_else(|| panic!("{name} in {url}"))
}

/// The seller starts connecting `shop`: the draft connection.
pub async fn start_connect(app: &TestApp, seller: &TestActor, shop: &str) -> Uuid {
    let (status, body) = api(
        app,
        "POST",
        "/v1/connectors",
        Some(&seller.token),
        &json!({ "provider": "shopify", "domain": shop }),
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::CREATED, "connect: {body}");
    assert_eq!(body["connection"]["status"], "draft");
    body["connection"]["id"]
        .as_str()
        .expect("connection id")
        .parse()
        .expect("uuid")
}

/// Saves the merchant's app credentials on a connection.
pub async fn save_credentials(
    app: &TestApp,
    seller: &TestActor,
    connection: Uuid,
    client_id: &str,
    client_secret: &str,
) -> (axum::http::StatusCode, Value) {
    api(
        app,
        "PUT",
        &format!("/v1/connectors/{connection}/credentials"),
        Some(&seller.token),
        &json!({ "client_id": client_id, "client_secret": client_secret }),
    )
    .await
}

/// The store's launch to a connection's App URL. Returns the status and the
/// `Location` it redirected to, if any.
pub async fn launch(
    app: &TestApp,
    connection: Uuid,
    shop: &str,
    secret: &str,
) -> (axum::http::StatusCode, Option<String>, Value) {
    let (status, headers, body) = raw(
        app.router.clone(),
        "GET",
        &format!(
            "/v1/connectors/shopify/c/{connection}/launch?{}",
            launch_query(shop, secret)
        ),
        &[],
        Vec::new(),
    )
    .await;
    let location = headers
        .get("location")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    (status, location, as_json(&body))
}

pub async fn oauth_callback(
    app: &TestApp,
    connection: Uuid,
    query: &str,
) -> (axum::http::StatusCode, axum::http::HeaderMap, Vec<u8>) {
    raw(
        app.router.clone(),
        "GET",
        &format!("/v1/connectors/shopify/c/{connection}/oauth/callback?{query}"),
        &[],
        Vec::new(),
    )
    .await
}

/// The full Shopify install with the default test app: the seller's connect
/// request, the saved credentials, the store's launch and the OAuth callback.
pub async fn connect_shop(app: &TestApp, seller: &TestActor, shop: &str) -> Uuid {
    connect_shop_with(app, seller, shop, TEST_CLIENT_ID, TEST_APP_SECRET).await
}

pub async fn connect_shop_with(
    app: &TestApp,
    seller: &TestActor,
    shop: &str,
    client_id: &str,
    client_secret: &str,
) -> Uuid {
    let id = start_connect(app, seller, shop).await;
    let (status, body) = save_credentials(app, seller, id, client_id, client_secret).await;
    assert_eq!(status, axum::http::StatusCode::OK, "credentials: {body}");
    let (status, location, body) = launch(app, id, shop, client_secret).await;
    assert_eq!(status, axum::http::StatusCode::SEE_OTHER, "launch: {body}");
    let state = query_param(&location.expect("launch redirects"), "state");
    let (status, headers, bytes) =
        oauth_callback(app, id, &format!("state={state}&code=good")).await;
    assert_eq!(
        status,
        axum::http::StatusCode::OK,
        "callback: {:?} {}",
        headers,
        String::from_utf8_lossy(&bytes)
    );
    id
}

/// The full WooCommerce install: the seller's connect request and the
/// store's authorization callback.
pub async fn connect_woo_shop(app: &TestApp, seller: &TestActor, shop: &str) -> Uuid {
    let (status, started) = api(
        app,
        "POST",
        "/v1/connectors",
        Some(&seller.token),
        &json!({ "provider": "woocommerce", "domain": shop }),
    )
    .await;
    assert_eq!(
        status,
        axum::http::StatusCode::CREATED,
        "woo connect: {started}"
    );
    let id: Uuid = started["connection"]["id"]
        .as_str()
        .expect("connection id")
        .parse()
        .expect("uuid");
    let nonce = query_param(
        started["authorize_url"].as_str().expect("wc-auth url"),
        "user_id",
    );
    let (status, _, body) = raw(
        app.router.clone(),
        "POST",
        "/v1/connectors/woocommerce/oauth/callback",
        &[("content-type", "application/json")],
        serde_json::to_vec(&json!({
            "user_id": nonce,
            "consumer_key": "ck_test",
            "consumer_secret": "cs_test",
        }))
        .expect("body"),
    )
    .await;
    assert_eq!(
        status,
        axum::http::StatusCode::OK,
        "woo callback: {}",
        String::from_utf8_lossy(&body)
    );
    id
}

pub async fn map_listing(
    app: &TestApp,
    seller: &TestActor,
    connection: Uuid,
    listing_id: &str,
    product: &str,
    variant: &str,
) {
    let (status, body) = api(
        app,
        "PUT",
        &format!("/v1/connectors/{connection}/mappings"),
        Some(&seller.token),
        &json!({ "mappings": [{
            "listing_id": listing_id,
            "provider_product_id": product,
            "provider_variant_id": variant,
            "sku": "BOOT-42",
        }] }),
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::OK, "map: {body}");
}

/// The newest Shopify connection recorded for a shop.
pub async fn connection_for(app: &TestApp, shop: &str) -> Uuid {
    sqlx::query_scalar(
        "SELECT id FROM connector_connections WHERE provider = 'shopify' AND shop = $1 \
         ORDER BY updated_at DESC LIMIT 1",
    )
    .bind(shop)
    .fetch_one(&app.pool)
    .await
    .expect("a connection for the shop")
}

/// A Shopify-style webhook to the shop's connection URL, signed with the
/// default test app's client secret.
pub async fn webhook(
    app: &TestApp,
    shop: &str,
    event_id: &str,
    topic: &str,
    body: &Value,
) -> (axum::http::StatusCode, Value) {
    let bytes = serde_json::to_vec(body).expect("webhook body serializes");
    signed_webhook(app, shop, event_id, topic, bytes, TEST_APP_SECRET).await
}

pub async fn signed_webhook(
    app: &TestApp,
    shop: &str,
    event_id: &str,
    topic: &str,
    bytes: Vec<u8>,
    secret: &str,
) -> (axum::http::StatusCode, Value) {
    let connection = connection_for(app, shop).await;
    post_signed(
        app,
        &format!("/v1/connectors/shopify/c/{connection}/webhooks"),
        shop,
        event_id,
        topic,
        bytes,
        secret,
    )
    .await
}

pub async fn post_signed(
    app: &TestApp,
    path: &str,
    shop: &str,
    event_id: &str,
    topic: &str,
    bytes: Vec<u8>,
    secret: &str,
) -> (axum::http::StatusCode, Value) {
    let signature = sign(secret, &bytes);
    let (status, _, response) = raw(
        app.router.clone(),
        "POST",
        path,
        &[
            ("content-type", "application/json"),
            ("x-test-shop", shop),
            ("x-test-event-id", event_id),
            ("x-test-topic", topic),
            ("x-test-signature", &signature),
        ],
        bytes,
    )
    .await;
    (status, as_json(&response))
}

pub async fn push_state(
    pool: &PgPool,
    order_id: &str,
) -> (String, Option<String>, Option<String>, i32) {
    sqlx::query_as(
        "SELECT state, external_id, quarantine_reason, attempts FROM connector_order_push \
         WHERE pubky_order_id = $1::uuid",
    )
    .bind(order_id)
    .fetch_one(pool)
    .await
    .expect("push row exists")
}
