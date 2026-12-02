use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use tokio_util::sync::CancellationToken;

use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::factory::ServiceFactory;
use crate::core::running::{RunningService, StopMode};
use crate::core::service::{Service, ServiceContext, ServiceId, ServiceMeta};
use crate::core::spec::ServiceSpec;
use crate::core::state::{ExitReason, ServiceExit};

/// Built-in kind name for runtime-configured WebSocket clients.
pub const WEBSOCKET_CLIENT_KIND: &str = "websocket-client";

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Events observed by subscribers of a [`WebSocketClient`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "type", content = "data")]
#[non_exhaustive]
pub enum WebSocketEvent {
    Connected,
    Disconnected { reason: String },
    Text(String),
    Binary(Vec<u8>),
    Closed,
}

/// Cloneable handle to a supervised WebSocket connection. Text/binary sends
/// are queued while the connection is being re-established.
#[derive(Clone)]
pub struct WebSocketClient {
    inner: Arc<ClientInner>,
}

struct ClientInner {
    id: ServiceId,
    command_tx: mpsc::Sender<Command>,
    events: broadcast::Sender<WebSocketEvent>,
    connected: AtomicBool,
}

impl WebSocketClient {
    pub async fn send_text(&self, text: impl Into<String>) -> Result<(), BackgroundError> {
        self.send(Command::Text(text.into())).await
    }

    pub async fn send_binary(&self, data: Vec<u8>) -> Result<(), BackgroundError> {
        self.send(Command::Binary(data)).await
    }

    /// Subscribes to connection and message events. Slow subscribers may miss
    /// events; the capacity is configured on the service.
    pub fn subscribe(&self) -> broadcast::Receiver<WebSocketEvent> {
        self.inner.events.subscribe()
    }

    pub fn is_connected(&self) -> bool {
        self.inner.connected.load(Ordering::SeqCst)
    }

    pub fn id(&self) -> &ServiceId {
        &self.inner.id
    }

    async fn send(&self, command: Command) -> Result<(), BackgroundError> {
        self.inner.command_tx.send(command).await.map_err(|_| {
            BackgroundError::new(ErrorCode::NotReady, "websocket client is no longer running")
                .with_service_id(self.inner.id.clone())
        })
    }
}

enum Command {
    Text(String),
    Binary(Vec<u8>),
}

/// JSON configuration for a managed WebSocket client.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebSocketClientConfig {
    pub url: String,
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    #[serde(default = "default_reconnect_min_ms")]
    pub reconnect_min_ms: u64,
    #[serde(default = "default_reconnect_max_ms")]
    pub reconnect_max_ms: u64,
    #[serde(default = "default_queue_capacity")]
    pub queue_capacity: usize,
    #[serde(default = "default_event_capacity")]
    pub event_capacity: usize,
    #[serde(default = "default_true")]
    pub require_initial_connection: bool,
}

/// Code-first builder for a supervised WebSocket client service.
pub struct WebSocketClientServiceBuilder {
    id: ServiceId,
    url: String,
    connect_timeout: Duration,
    reconnect_min: Duration,
    reconnect_max: Duration,
    queue_capacity: usize,
    event_capacity: usize,
    require_initial_connection: bool,
    auto_start: bool,
}

impl WebSocketClientServiceBuilder {
    pub fn new(id: impl Into<ServiceId>, url: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            url: url.into(),
            connect_timeout: Duration::from_millis(default_connect_timeout_ms()),
            reconnect_min: Duration::from_millis(default_reconnect_min_ms()),
            reconnect_max: Duration::from_millis(default_reconnect_max_ms()),
            queue_capacity: default_queue_capacity(),
            event_capacity: default_event_capacity(),
            require_initial_connection: true,
            auto_start: false,
        }
    }

    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout.max(Duration::from_millis(1));
        self
    }

    /// Sets the reconnect backoff bounds. The delay doubles after each failed
    /// attempt and resets after a successful connection.
    pub fn reconnect(mut self, min: Duration, max: Duration) -> Self {
        self.reconnect_min = min.max(Duration::from_millis(1));
        self.reconnect_max = max.max(self.reconnect_min);
        self
    }

    pub fn queue_capacity(mut self, capacity: usize) -> Self {
        self.queue_capacity = capacity.max(1);
        self
    }

    pub fn event_capacity(mut self, capacity: usize) -> Self {
        self.event_capacity = capacity.max(1);
        self
    }

    /// When true (the default), start fails if the first connection attempt
    /// fails. When false, the service runs and reconnects in the background.
    pub fn require_initial_connection(mut self, required: bool) -> Self {
        self.require_initial_connection = required;
        self
    }

    pub fn auto_start(mut self, auto_start: bool) -> Self {
        self.auto_start = auto_start;
        self
    }

    pub fn build(self) -> Result<ServiceSpec, BackgroundError> {
        validate_url(&self.id, &self.url)?;
        let meta = ServiceMeta {
            id: self.id.clone(),
            name: self.id.to_string(),
            kind: WEBSOCKET_CLIENT_KIND.into(),
            description: Some("supervised WebSocket client".into()),
            tags: vec![],
        };
        Ok(ServiceSpec::new(Arc::new(WebSocketClientService {
            meta,
            config: ClientConfig {
                url: self.url,
                connect_timeout: self.connect_timeout,
                reconnect_min: self.reconnect_min,
                reconnect_max: self.reconnect_max,
                queue_capacity: self.queue_capacity,
                event_capacity: self.event_capacity,
                require_initial_connection: self.require_initial_connection,
            },
        }))
        .with_auto_start(self.auto_start))
    }
}

/// Factory for `"websocket-client"` JSON services.
#[derive(Default)]
pub struct WebSocketClientFactory;

impl WebSocketClientFactory {
    pub fn new() -> Self {
        Self
    }
}

impl ServiceFactory for WebSocketClientFactory {
    fn kind(&self) -> &'static str {
        WEBSOCKET_CLIENT_KIND
    }

    fn allows_dynamic_create(&self) -> bool {
        true
    }

    fn create(
        &self,
        id: ServiceId,
        config: serde_json::Value,
    ) -> Result<ServiceSpec, BackgroundError> {
        let config: WebSocketClientConfig = serde_json::from_value(config).map_err(|error| {
            BackgroundError::new(ErrorCode::InvalidConfig, error.to_string())
                .with_service_id(id.clone())
        })?;
        WebSocketClientServiceBuilder::new(id, config.url)
            .connect_timeout(Duration::from_millis(config.connect_timeout_ms.max(1)))
            .reconnect(
                Duration::from_millis(config.reconnect_min_ms.max(1)),
                Duration::from_millis(config.reconnect_max_ms.max(1)),
            )
            .queue_capacity(config.queue_capacity)
            .event_capacity(config.event_capacity)
            .require_initial_connection(config.require_initial_connection)
            .build()
    }
}

struct ClientConfig {
    url: String,
    connect_timeout: Duration,
    reconnect_min: Duration,
    reconnect_max: Duration,
    queue_capacity: usize,
    event_capacity: usize,
    require_initial_connection: bool,
}

struct WebSocketClientService {
    meta: ServiceMeta,
    config: ClientConfig,
}

#[async_trait]
impl Service for WebSocketClientService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        let cancel = CancellationToken::new();
        let initial = connect_once(&self.config.url, self.config.connect_timeout, &cancel).await;
        let initial = match initial {
            Ok(socket) => Some(socket),
            Err(reason) if self.config.require_initial_connection => {
                return Err(BackgroundError::new(
                    ErrorCode::StartFailed,
                    format!(
                        "failed to connect to WebSocket '{}': {reason}",
                        self.config.url
                    ),
                )
                .with_service_id(ctx.id.clone()));
            }
            Err(_) => None,
        };

        let (command_tx, command_rx) = mpsc::channel(self.config.queue_capacity);
        let (events, _) = broadcast::channel(self.config.event_capacity);
        let inner = Arc::new(ClientInner {
            id: ctx.id.clone(),
            command_tx,
            events: events.clone(),
            connected: AtomicBool::new(initial.is_some()),
        });
        let client = WebSocketClient {
            inner: inner.clone(),
        };
        ctx.provide_service(Arc::new(client))?;

        if initial.is_some() {
            let _ = events.send(WebSocketEvent::Connected);
        }

        let task = tokio::spawn(run_client(
            inner.clone(),
            self.config.url.clone(),
            self.config.connect_timeout,
            self.config.reconnect_min,
            self.config.reconnect_max,
            command_rx,
            cancel.clone(),
            initial,
        ));

        Ok(Box::new(WebSocketRunning {
            cancel,
            task: Some(task),
            inner,
        }))
    }
}

struct WebSocketRunning {
    cancel: CancellationToken,
    task: Option<JoinHandle<()>>,
    inner: Arc<ClientInner>,
}

#[async_trait]
impl RunningService for WebSocketRunning {
    async fn stop(&mut self, _mode: StopMode) -> Result<(), BackgroundError> {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            let abort = task.abort_handle();
            if tokio::time::timeout(Duration::from_secs(1), task)
                .await
                .is_err()
            {
                abort.abort();
            }
        }
        self.inner.connected.store(false, Ordering::SeqCst);
        Ok(())
    }

    async fn wait(&mut self) -> ServiceExit {
        self.cancel.cancelled().await;
        ServiceExit {
            code: None,
            signal: None,
            reason: ExitReason::Completed,
            at: now_ms(),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_client(
    inner: Arc<ClientInner>,
    url: String,
    connect_timeout: Duration,
    reconnect_min: Duration,
    reconnect_max: Duration,
    mut command_rx: mpsc::Receiver<Command>,
    cancel: CancellationToken,
    mut socket: Option<Socket>,
) {
    let mut delay = reconnect_min;

    loop {
        if cancel.is_cancelled() {
            break;
        }

        if socket.is_none() {
            match connect_once(&url, connect_timeout, &cancel).await {
                Ok(stream) => {
                    socket = Some(stream);
                    delay = reconnect_min;
                    inner.connected.store(true, Ordering::SeqCst);
                    let _ = inner.events.send(WebSocketEvent::Connected);
                }
                Err(reason) => {
                    if cancel.is_cancelled() {
                        break;
                    }
                    inner.connected.store(false, Ordering::SeqCst);
                    let _ = inner.events.send(WebSocketEvent::Disconnected {
                        reason: reason.clone(),
                    });
                    if sleep_or_cancel(delay, &cancel).await {
                        break;
                    }
                    delay = next_delay(delay, reconnect_max);
                    continue;
                }
            }
        }

        let Some(stream) = socket.take() else {
            continue;
        };
        let end = run_connection(stream, &inner, &mut command_rx, &cancel).await;
        inner.connected.store(false, Ordering::SeqCst);
        if cancel.is_cancelled() {
            break;
        }
        match end {
            ConnectionEnd::Cancelled => break,
            ConnectionEnd::Closed => {
                let _ = inner.events.send(WebSocketEvent::Closed);
            }
            ConnectionEnd::Error(reason) => {
                let _ = inner.events.send(WebSocketEvent::Disconnected { reason });
            }
        }
        if sleep_or_cancel(delay, &cancel).await {
            break;
        }
        delay = next_delay(delay, reconnect_max);
    }

    inner.connected.store(false, Ordering::SeqCst);
}

enum ConnectionEnd {
    Cancelled,
    Closed,
    Error(String),
}

async fn run_connection(
    socket: Socket,
    inner: &Arc<ClientInner>,
    command_rx: &mut mpsc::Receiver<Command>,
    cancel: &CancellationToken,
) -> ConnectionEnd {
    let (mut sink, mut stream) = socket.split();

    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                let _ = sink.close().await;
                return ConnectionEnd::Cancelled;
            }
            command = command_rx.recv() => {
                let message = match command {
                    Some(Command::Text(text)) => Message::Text(text.into()),
                    Some(Command::Binary(data)) => Message::Binary(data.into()),
                    None => {
                        let _ = sink.close().await;
                        return ConnectionEnd::Cancelled;
                    }
                };
                if let Err(error) = sink.send(message).await {
                    return ConnectionEnd::Error(error.to_string());
                }
            }
            incoming = stream.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        let _ = inner.events.send(WebSocketEvent::Text(text.to_string()));
                    }
                    Some(Ok(Message::Binary(data))) => {
                        let _ = inner.events.send(WebSocketEvent::Binary(data.to_vec()));
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if let Err(error) = sink.send(Message::Pong(payload)).await {
                            return ConnectionEnd::Error(error.to_string());
                        }
                    }
                    Some(Ok(Message::Close(_))) => {
                        let _ = sink.close().await;
                        return ConnectionEnd::Closed;
                    }
                    Some(Ok(_)) => {}
                    Some(Err(error)) => return ConnectionEnd::Error(error.to_string()),
                    None => return ConnectionEnd::Closed,
                }
            }
        }
    }
}

async fn connect_once(
    url: &str,
    timeout: Duration,
    cancel: &CancellationToken,
) -> Result<Socket, String> {
    let attempt = tokio::time::timeout(timeout, connect_async(url));
    tokio::select! {
        _ = cancel.cancelled() => Err("cancelled".into()),
        result = attempt => match result {
            Ok(Ok((socket, _response))) => Ok(socket),
            Ok(Err(error)) => Err(error.to_string()),
            Err(_) => Err(format!("connection timed out after {timeout:?}")),
        }
    }
}

async fn sleep_or_cancel(delay: Duration, cancel: &CancellationToken) -> bool {
    tokio::select! {
        _ = cancel.cancelled() => true,
        _ = tokio::time::sleep(delay) => false,
    }
}

fn next_delay(delay: Duration, max: Duration) -> Duration {
    delay.saturating_mul(2).min(max)
}

fn validate_url(id: &ServiceId, url: &str) -> Result<(), BackgroundError> {
    let trimmed = url.trim();
    let valid = trimmed
        .split_once("://")
        .map(|(scheme, rest)| {
            !rest.is_empty()
                && (scheme.eq_ignore_ascii_case("ws") || scheme.eq_ignore_ascii_case("wss"))
        })
        .unwrap_or(false);
    if !valid {
        return Err(BackgroundError::new(
            ErrorCode::InvalidConfig,
            format!("WebSocket URL '{url}' must use ws:// or wss://"),
        )
        .with_service_id(id.clone()));
    }
    Ok(())
}

fn default_connect_timeout_ms() -> u64 {
    5_000
}

fn default_reconnect_min_ms() -> u64 {
    500
}

fn default_reconnect_max_ms() -> u64 {
    30_000
}

fn default_queue_capacity() -> usize {
    64
}

fn default_event_capacity() -> usize {
    256
}

fn default_true() -> bool {
    true
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
