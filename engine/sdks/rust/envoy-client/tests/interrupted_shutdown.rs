//! An envoy that stops while it still hosts actors must revoke them locally.
//!
//! A graceful shutdown waits for the engine to stop every actor. When the engine never stops
//! one and the host forces the envoy to stop, dropping the actor's handle alone ends the
//! envoy-side task without calling `on_actor_stop`, so the runtime's actor is never torn down.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use rivet_envoy_client::actor::ToActor;
use rivet_envoy_client::async_counter::AsyncCounter;
use rivet_envoy_client::config::{
	BoxFuture, EnvoyCallbacks, EnvoyConfig, HttpRequest, HttpResponse, WebSocketHandler,
	WebSocketSender,
};
use rivet_envoy_client::context::{SharedContext, WsTxMessage};
use rivet_envoy_client::envoy::{EnvoyContext, ToEnvoyMessage, envoy_loop, send_to_envoy_tx};
use rivet_envoy_client::handle::EnvoyHandle;
use rivet_envoy_client::utils::BufferMap;
use rivet_envoy_protocol as protocol;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TryRecvError;

struct IdleCallbacks;

impl EnvoyCallbacks for IdleCallbacks {
	fn on_actor_start(
		&self,
		_handle: EnvoyHandle,
		_actor_id: String,
		_generation: u32,
		_config: protocol::ActorConfig,
		_preloaded_kv: Option<protocol::PreloadedKv>,
	) -> BoxFuture<anyhow::Result<()>> {
		Box::pin(async { Ok(()) })
	}

	fn on_shutdown(&self) {}

	fn fetch(
		&self,
		_handle: EnvoyHandle,
		_actor_id: String,
		_gateway_id: protocol::GatewayId,
		_request_id: protocol::RequestId,
		_request: HttpRequest,
	) -> BoxFuture<anyhow::Result<HttpResponse>> {
		Box::pin(async { anyhow::bail!("fetch should not be called in command tests") })
	}

	fn websocket(
		&self,
		_handle: EnvoyHandle,
		_actor_id: String,
		_gateway_id: protocol::GatewayId,
		_request_id: protocol::RequestId,
		_request: HttpRequest,
		_path: String,
		_headers: HashMap<String, String>,
		_is_hibernatable: bool,
		_is_restoring_hibernatable: bool,
		_sender: WebSocketSender,
	) -> BoxFuture<anyhow::Result<WebSocketHandler>> {
		Box::pin(async { anyhow::bail!("websocket should not be called in command tests") })
	}

	fn can_hibernate(
		&self,
		_actor_id: &str,
		_gateway_id: &protocol::GatewayId,
		_request_id: &protocol::RequestId,
		_request: &HttpRequest,
	) -> BoxFuture<anyhow::Result<bool>> {
		Box::pin(async { Ok(false) })
	}
}

fn new_envoy_context() -> (EnvoyContext, mpsc::UnboundedReceiver<ToEnvoyMessage>) {
	let (envoy_tx, envoy_rx) = mpsc::unbounded_channel();
	let shared = Arc::new(SharedContext {
		config: EnvoyConfig {
			version: 1,
			endpoint: "http://127.0.0.1:1".to_string(),
			token: None,
			namespace: "test".to_string(),
			pool_name: "test".to_string(),
			prepopulate_actor_names: HashMap::new(),
			metadata: None,
			not_global: true,
			debug_latency_ms: None,
			callbacks: Arc::new(IdleCallbacks),
		},
		envoy_key: parking_lot::RwLock::new("test-envoy".to_string()),
		envoy_tx,
		actors: Arc::new(std::sync::Mutex::new(HashMap::new())),
		actors_notify: Arc::new(tokio::sync::Notify::new()),
		live_tunnel_requests: Arc::new(std::sync::Mutex::new(HashMap::new())),
		pending_hibernation_restores: Arc::new(std::sync::Mutex::new(HashMap::new())),
		ws_tx: Arc::new(tokio::sync::Mutex::new(
			None::<mpsc::UnboundedSender<WsTxMessage>>,
		)),
		http_ws_tx: Arc::new(tokio::sync::Mutex::new(None)),
		connection_session: std::sync::atomic::AtomicU64::new(0),
		next_connection_session: std::sync::atomic::AtomicU64::new(0),
		connection_session_tx: tokio::sync::watch::channel(0).0,
		protocol_metadata: Arc::new(tokio::sync::Mutex::new(None)),
		shutting_down: std::sync::atomic::AtomicBool::new(false),
		last_ping_ts: std::sync::atomic::AtomicI64::new(0),
		stopped_tx: tokio::sync::watch::channel(false).0,
	});
	let ctx = EnvoyContext {
		shared,
		shutting_down: false,
		actors: HashMap::new(),
		pending_events: HashMap::new(),
		buffered_actor_messages: HashMap::new(),
		kv_requests: HashMap::new(),
		next_kv_request_id: 0,
		sqlite_requests: HashMap::new(),
		next_sqlite_request_id: 0,
		remote_sqlite_requests: HashMap::new(),
		next_remote_sqlite_request_id: 0,
		request_to_actor: BufferMap::new(),
		http_request_routes: BufferMap::new(),
		http_message_indices: BufferMap::new(),
		http_request_cancellations: HashMap::new(),
		buffered_messages: Vec::new(),
		processed_command_idx: HashMap::new(),
		completed_http_requests: Default::default(),
	};
	(ctx, envoy_rx)
}

/// Runs the loop until it exits on a forced stop, with a bound so a regression fails fast.
async fn run_forced_stop(ctx: EnvoyContext, envoy_rx: mpsc::UnboundedReceiver<ToEnvoyMessage>) {
	send_to_envoy_tx(&ctx.shared, ToEnvoyMessage::Stop)
		.unwrap_or_else(|_| panic!("the envoy loop receiver must still be open"));
	let (start_tx, _start_rx) = tokio::sync::watch::channel(());
	tokio::time::timeout(Duration::from_secs(5), envoy_loop(ctx, envoy_rx, start_tx))
		.await
		.expect("the envoy loop must exit on a forced stop");
}

#[tokio::test]
async fn forced_stop_tells_hosted_actors_they_are_lost() {
	let (mut ctx, envoy_rx) = new_envoy_context();
	let shared = ctx.shared.clone();
	let mut stopped_rx = shared.stopped_tx.subscribe();

	let (actor_tx, mut actor_rx) = mpsc::unbounded_channel::<ToActor>();
	ctx.insert_actor(
		"actor-a".to_string(),
		3,
		actor_tx,
		Arc::new(AsyncCounter::new()),
		"counter".to_string(),
		1,
	);

	run_forced_stop(ctx, envoy_rx).await;

	assert!(
		matches!(actor_rx.try_recv(), Ok(ToActor::Lost)),
		"an actor the engine never stopped must be told to stop locally"
	);
	assert!(
		matches!(actor_rx.try_recv(), Err(TryRecvError::Disconnected)),
		"the envoy must drop its handle after the lost signal, not before"
	);
	assert!(
		shared
			.actors
			.lock()
			.expect("shared actor registry poisoned")
			.is_empty(),
		"shared actor registry must be cleared"
	);
	assert!(
		*stopped_rx.borrow_and_update(),
		"the loop must report it stopped"
	);
}

/// An actor whose task already finished has nothing left to revoke.
#[tokio::test]
async fn forced_stop_skips_actors_that_already_stopped() {
	let (mut ctx, envoy_rx) = new_envoy_context();

	let (running_tx, mut running_rx) = mpsc::unbounded_channel::<ToActor>();
	ctx.insert_actor(
		"actor-running".to_string(),
		1,
		running_tx,
		Arc::new(AsyncCounter::new()),
		"counter".to_string(),
		1,
	);
	let (stopped_tx, stopped_rx) = mpsc::unbounded_channel::<ToActor>();
	drop(stopped_rx);
	ctx.insert_actor(
		"actor-stopped".to_string(),
		1,
		stopped_tx,
		Arc::new(AsyncCounter::new()),
		"counter".to_string(),
		1,
	);

	run_forced_stop(ctx, envoy_rx).await;

	assert!(matches!(running_rx.try_recv(), Ok(ToActor::Lost)));
	assert!(matches!(
		running_rx.try_recv(),
		Err(TryRecvError::Disconnected)
	));
}
