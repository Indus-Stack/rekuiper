//! # rekuiper-server
//!
//! Embeddable Axum REST control plane, streaming execution engine, declarative
//! GitOps reconciler, edge fleet agent, and Prometheus metrics server for
//! [rekuiper](https://rekuiper.indramqtt.com).
//!
//! ## Modules
//!
//! - [`routes`]: Axum router builder ([`routes::create_router`]), shared
//!   [`routes::AppState`], live rule-test SSE router, and Prometheus handler.
//! - [`handlers`]: HTTP endpoints compatible with the LF Edge eKuiper REST API.
//! - [`engine`]: Rule worker orchestration, SQL evaluation, window execution,
//!   lookup caches, and resilient sink delivery.
//! - [`declarative`]: Declarative manifest reconciliation, hot-reload watcher,
//!   and watchdog rollback.
//! - [`sink_cache`]: Fingerprinted in-memory and disk-backed retry caches.
//! - [`agent`] & [`fleet`]: Outbound edge tunnel agent and fleet registry.
//! - [`secrets`]: Secret substitution and credential redaction helpers.
//!
//! ## Example
//!
//! ```rust,no_run
//! use rekuiper_conf::KuiperConfig;
//! use rekuiper_server::{start_server_with_options, ServerOptions};
//!
//! # #[tokio::main]
//! # async fn main() -> anyhow::Result<()> {
//! let config = KuiperConfig::default();
//! let options = ServerOptions {
//!     declarative_path: Some("pipelines.yaml".into()),
//!     declarative_watch: true,
//!     ..Default::default()
//! };
//! start_server_with_options(config, "2027.1.1".to_string(), options).await
//! # }
//! ```

#![recursion_limit = "256"]

pub mod agent;
pub mod comms;
pub mod declarative;
pub mod engine;
pub mod fleet;
pub mod handlers;
pub mod routes;
pub mod secrets;
pub mod sink_cache;
pub mod state;
pub mod testing;

use anyhow::Result;
use parking_lot::RwLock;
use rekuiper_conf::KuiperConfig;
use rekuiper_core::{
    PluginManager, RuleManager, SchemaManager, SqliteKvStore, StreamBus, StreamManager,
    TableManager,
};
use routes::{
    create_router, load_config_maps, prometheus_metrics_handler, restore_running_rules,
    test_sse_router, AppState,
};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Instant;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

#[derive(Debug, Clone, Default)]
pub struct ServerOptions {
    pub declarative_path: Option<std::path::PathBuf>,
    pub declarative_watch: bool,
    pub control_plane_url: Option<String>,
    pub device_id: Option<String>,
    pub device_name: Option<String>,
    pub plant: Option<String>,
    pub region: Option<String>,
    pub device_type: Option<String>,
    pub fleet_token: Option<String>,
    pub enable_ui: bool,
    pub ui_allow_ip: Option<Vec<String>>,
    pub ui_password: Option<String>,
    pub etc_dir: Option<std::path::PathBuf>,
}

pub async fn start_server(config: KuiperConfig, version: String) -> Result<()> {
    start_server_with_options(config, version, ServerOptions::default()).await
}

pub async fn start_server_with_options(
    mut config: KuiperConfig,
    version: String,
    options: ServerOptions,
) -> Result<()> {
    if options.fleet_token.is_some() {
        config.basic.fleet_token = options.fleet_token.clone();
    }
    if options.enable_ui {
        config.basic.enable_ui = true;
    }
    if let Some(ref allow) = options.ui_allow_ip {
        config.basic.ui_ip_allowlist = allow.clone();
    }
    if options.ui_password.is_some() {
        config.basic.ui_password = options.ui_password.clone();
    }
    if config.basic.rest_tls.is_some() {
        anyhow::bail!(
            "basic.restTls is not supported: terminate HTTPS at a trusted reverse proxy and remove restTls"
        );
    }
    if config
        .basic
        .ui_password
        .as_deref()
        .is_some_and(|password| password.len() < 16)
    {
        anyhow::bail!("the management password must be at least 16 characters");
    }
    if config.basic.authentication
        && (config.basic.jwt_issuer.as_deref().is_none_or(str::is_empty)
            || config
                .basic
                .jwt_audience
                .as_deref()
                .is_none_or(str::is_empty)
            || !(60..=86_400).contains(&config.basic.jwt_max_ttl_seconds))
    {
        anyhow::bail!("JWT authentication requires jwtIssuer, jwtAudience, and a 60..86400 second jwtMaxTtlSeconds");
    }
    let rest_ip: IpAddr = config.basic.rest_ip.parse()?;
    let sse_ip: IpAddr = config.basic.http_server_ip.parse()?;
    let has_admin_auth = config.basic.authentication
        || config
            .basic
            .ui_password
            .as_deref()
            .is_some_and(|password| password.len() >= 16);
    if (!rest_ip.is_loopback() || !sse_ip.is_loopback()) && !has_admin_auth {
        anyhow::bail!(
            "non-loopback REST/SSE listeners require JWT authentication or a UI password of at least 16 characters"
        );
    }
    let cors = configured_cors(&config.basic.cors_allowed_origins)?;
    let init_start = Instant::now();
    let is_declarative = options.declarative_path.is_some();

    // Embedded KV persistence: honors `store.type` ("memory" -> MemKvStore,
    // default "sqlite" -> `data/sqliteKV.db`).
    let kv: Arc<dyn rekuiper_core::KvStore> = if config.store.r#type.eq_ignore_ascii_case("memory")
    {
        Arc::new(rekuiper_core::MemKvStore::new())
    } else {
        Arc::new(SqliteKvStore::new("data/sqliteKV.db").await?)
    };
    let stream_bus = StreamBus::new();
    let stream_manager = StreamManager::new_with_kv(kv.clone());
    let rule_manager = RuleManager::new_with_kv(stream_bus.clone(), kv.clone());
    let table_manager = TableManager::new_with_kv(kv.clone());
    let schema_manager = SchemaManager::new_with_kv(kv.clone());
    let plugin_manager = PluginManager::new_with_kv(kv.clone());

    let fleet = Arc::new(fleet::FleetManager::new_with_kv(kv.clone()));

    let state = AppState {
        start_time: Instant::now(),
        version,
        config: Arc::new(RwLock::new(config.clone())),
        stream_manager,
        table_manager,
        rule_manager,
        schema_manager,
        plugin_manager,
        stream_bus,
        connections: Arc::new(RwLock::new(HashMap::new())),
        source_configs: Arc::new(RwLock::new(HashMap::new())),
        sink_configs: Arc::new(RwLock::new(HashMap::new())),
        config_op_lock: Arc::new(tokio::sync::Mutex::new(())),
        ruletests: Arc::new(RwLock::new(HashMap::new())),
        source_cancels: Arc::new(RwLock::new(HashMap::new())),
        stream_active_rules: Arc::new(RwLock::new(HashMap::new())),
        stream_source_cancels: Arc::new(RwLock::new(HashMap::new())),
        rule_streams: Arc::new(RwLock::new(HashMap::new())),
        stream_attach_meta: Arc::new(RwLock::new(HashMap::new())),
        stream_field_masks: Arc::new(RwLock::new(HashMap::new())),
        stream_rule_field_masks: Arc::new(RwLock::new(HashMap::new())),
        http_push_endpoints: Arc::new(RwLock::new(HashMap::new())),
        http_client: reqwest::Client::builder()
            .tcp_nodelay(true)
            .build()
            .unwrap_or_default(),
        trace_manager: routes::TraceManager::new(),
        task_manager: routes::TaskManager::new(),
        portable_plugins: routes::create_default_portables(),
        services: routes::create_default_services(),
        js_udfs: routes::create_default_js_udfs(),
        latest_import_status: Arc::new(RwLock::new(routes::default_import_status())),
        kv: Some(kv.clone()),
        declarative_mode: is_declarative,
        declarative_path: options.declarative_path.clone(),
        declarative_watch: options.declarative_watch,
        active_rule_hashes: Arc::new(RwLock::new(HashMap::new())),
        declarative_reload_failures: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        comms_hub: comms::CommsHub::default(),
        last_watchdog_rollback: Arc::new(RwLock::new(None)),
        fleet: fleet.clone(),
        etc_dir: options.etc_dir.clone(),
    };

    if let Some(ref d_path) = options.declarative_path {
        tracing::info!("Initializing server in Declarative Mode from {:?}", d_path);
        declarative::reconcile_declarative_path(&state, d_path)
            .await
            .map_err(|e| anyhow::anyhow!("Declarative manifest initialization failed: {}", e))?;
        if options.declarative_watch {
            declarative::spawn_declarative_watcher(state.clone(), d_path.clone());
        }
    } else {
        state.stream_manager.load_from_kv(&kv).await?;
        state.table_manager.load_from_kv(&kv).await?;
        state.rule_manager.load_from_kv(&kv).await?;
        state.schema_manager.load_from_kv(&kv).await?;
        state.plugin_manager.load_from_kv(&kv).await?;
        state.fleet.load_from_kv(&kv).await?;
        let proto_schemas = state
            .schema_manager
            .load_proto_dir(std::path::Path::new("etc/schemas"));
        if proto_schemas > 0 {
            tracing::info!("Loaded {} schemas from etc/schemas", proto_schemas);
        }
        load_config_maps(&state).await?;
        restore_running_rules(&state).await;
    }

    // Dedicated ruletest SSE listener serving the documented
    // `http://<httpServerIp>:<httpServerPort>/test/:id` endpoint. A bind
    // failure only warns (the main router still serves `/test/:id`); the
    // reported ruletest port always names this configured endpoint.
    {
        let sse_state = state.clone();
        let sse_ip = config.basic.http_server_ip.clone();
        let sse_port = config.basic.http_server_port;
        tokio::spawn(async move {
            let addr: SocketAddr = format!("{}:{}", sse_ip, sse_port)
                .parse()
                .unwrap_or_else(|_| SocketAddr::from(([127, 0, 0, 1], sse_port)));
            match tokio::net::TcpListener::bind(addr).await {
                Ok(listener) => {
                    tracing::info!("Serving ruletest SSE on port http://{}/test", addr);
                    if let Err(e) = axum::serve(
                        listener,
                        test_sse_router(sse_state)
                            .into_make_service_with_connect_info::<SocketAddr>(),
                    )
                    .await
                    {
                        tracing::warn!("Ruletest SSE server error: {}", e);
                    }
                }
                Err(e) => {
                    tracing::warn!("Failed to bind ruletest SSE port {}: {}", sse_port, e);
                }
            }
        });
    }

    let app = create_router(state.clone())
        .layer(cors)
        .layer(TraceLayer::new_for_http());

    // Connect outbound edge agent loop if control_plane_url is provided
    let cp_url = options
        .control_plane_url
        .clone()
        .or_else(|| config.basic.control_plane_url.clone());
    if let Some(url) = cp_url {
        let dev_id = options
            .device_id
            .clone()
            .or_else(|| config.basic.device_id.clone())
            .unwrap_or_else(|| format!("device-{}", uuid::Uuid::new_v4().simple()));
        let meta = agent::AgentMetadata {
            device_id: dev_id.clone(),
            name: options
                .device_name
                .clone()
                .or_else(|| config.basic.device_name.clone())
                .unwrap_or_else(|| dev_id.clone()),
            plant: options
                .plant
                .clone()
                .or_else(|| config.basic.device_plant.clone())
                .unwrap_or_else(|| "Plant-Austin".to_string()),
            region: options
                .region
                .clone()
                .or_else(|| config.basic.device_region.clone())
                .unwrap_or_else(|| "US-South".to_string()),
            device_type: options
                .device_type
                .clone()
                .or_else(|| config.basic.device_type.clone())
                .unwrap_or_else(|| "IPC-Edge".to_string()),
            version: state.version.clone(),
        };
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        state
            .source_cancels
            .write()
            .entry("__agent__".to_string())
            .or_default()
            .push(cancel_tx);
        agent::spawn_agent_reconnect_loop(url, state.clone(), app.clone(), meta, cancel_rx);
    }

    // Dedicated Prometheus listener when enabled on its own port, mirroring
    // eKuiper's prome_init behaviour.
    if config.basic.prometheus && config.basic.prometheus_port != config.basic.rest_port {
        let prom_ip = config.basic.rest_ip.clone();
        let prom_port = config.basic.prometheus_port;
        let prom_app =
            axum::Router::new().route("/metrics", axum::routing::get(prometheus_metrics_handler));
        let prom_app = prom_app.with_state(state.clone());
        tokio::spawn(async move {
            let addr: SocketAddr = format!("{}:{}", prom_ip, prom_port)
                .parse()
                .unwrap_or_else(|_| SocketAddr::from(([127, 0, 0, 1], prom_port)));
            match tokio::net::TcpListener::bind(addr).await {
                Ok(listener) => {
                    tracing::info!("Serving prometheus metrics on port http://{}/metrics", addr);
                    if let Err(e) = axum::serve(listener, prom_app).await {
                        tracing::warn!("Prometheus metrics server error: {}", e);
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        "Failed to bind prometheus metrics port {}: {}",
                        prom_port,
                        e
                    );
                }
            }
        });
    }

    let addr: SocketAddr = format!("{}:{}", config.basic.rest_ip, config.basic.rest_port)
        .parse()
        .unwrap_or_else(|_| SocketAddr::from(([127, 0, 0, 1], config.basic.rest_port)));

    let rest_http_type = "http";
    println!(
        "Serving kuiper (version - {}) on port {}, and restful api on {}://{}.",
        state.version, config.basic.port, rest_http_type, addr
    );

    // Support EdgeX dual port (59720) concurrently alongside default port (9081)
    let edgex_port = 59720;
    if config.basic.rest_port != edgex_port {
        let edgex_ip = config.basic.rest_ip.clone();
        let edgex_app = app.clone();
        tokio::spawn(async move {
            let edgex_addr: SocketAddr = format!("{}:{}", edgex_ip, edgex_port)
                .parse()
                .unwrap_or_else(|_| SocketAddr::from(([127, 0, 0, 1], edgex_port)));
            if let Ok(listener) = tokio::net::TcpListener::bind(edgex_addr).await {
                tracing::info!("Serving EdgeX dual-port REST API on http://{}", edgex_addr);
                let _ = axum::serve(
                    listener,
                    edgex_app.into_make_service_with_connect_info::<SocketAddr>(),
                )
                .tcp_nodelay(true)
                .await;
            }
        });
    }

    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!("Server initialized and ready in {:?}", init_start.elapsed());
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .tcp_nodelay(true)
    .await?;

    Ok(())
}

fn configured_cors(origins: &[String]) -> Result<CorsLayer> {
    use axum::http::{header, HeaderValue, Method};
    if origins.is_empty() {
        return Ok(CorsLayer::new());
    }
    let mut allowed = Vec::with_capacity(origins.len());
    for origin in origins {
        let candidate = origin.trim_end_matches('/');
        let url = reqwest::Url::parse(candidate)?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
        {
            anyhow::bail!("basic.corsAllowedOrigins must contain exact HTTP(S) origins");
        }
        allowed.push(HeaderValue::from_str(candidate)?);
    }
    Ok(CorsLayer::new()
        .allow_origin(allowed)
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers([header::AUTHORIZATION, header::CONTENT_TYPE]))
}
