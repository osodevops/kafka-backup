//! Kafka client for protocol-level communication.

use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::messages::{ApiKey, RequestHeader, ResponseHeader};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::protocol::{Decodable, Encodable};
use socket2::{SockRef, TcpKeepalive};
use std::collections::HashMap;
use std::sync::atomic::{AtomicI32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::time::timeout;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::TlsConnector;
use tracing::{debug, trace, warn};

/// Client-side deadline for writing a request to the broker socket.
/// If the broker's receive buffer is full for this long, something is wrong.
pub const WRITE_TIMEOUT_SECS: u64 = 10;

/// Client-side deadline for receiving a broker response.
/// Restore produces default to acks=all with a 30s broker-side timeout, so this
/// must stay above that ceiling or slow replicated writes are misclassified as
/// connection failures while the broker may still be processing the request.
pub const RESPONSE_TIMEOUT_SECS: u64 = 60;

use crate::config::{IsolationLevel, KafkaConfig, SaslMechanism, SecurityProtocol};
use crate::error::KafkaError;
use crate::Result;

use super::connection_error::{connection_io_error, request_timeout_error};
use super::metadata::{BrokerMetadata, TopicMetadata};
use super::sasl::reauth::{ReauthContext, ReauthTiming};
use super::FetchResponse;
use super::ProduceResponse;

/// Kafka client for protocol-level operations
pub struct KafkaClient {
    /// Configuration
    config: KafkaConfig,

    /// Connection to the current broker
    pub(super) connection: Arc<Mutex<Option<BrokerConnection>>>,

    /// Broker metadata cache
    brokers: Arc<Mutex<HashMap<i32, BrokerMetadata>>>,

    /// Topic metadata cache
    #[allow(dead_code)]
    topics: Arc<Mutex<HashMap<String, TopicMetadata>>>,

    /// Correlation ID counter. `Arc` so the KIP-368 re-auth scheduler task
    /// (spawned from `sasl_plugin_auth`) can share the same monotonic
    /// counter as the main client.
    pub(super) correlation_id: Arc<AtomicI32>,

    /// Connections to consumer-group coordinators. Group-scoped requests must
    /// reach the group's coordinator, which is usually not the broker this
    /// client is connected to (#224).
    coordinators: Arc<Mutex<CoordinatorConnections>>,

    /// Source of `BrokerConnection::generation`: incremented on every
    /// connect and reconnect, so a KIP-368 re-auth task can tell whether
    /// the slot still holds the connection it was spawned for.
    connection_generation: Arc<AtomicU64>,

    /// When KIP-368 re-auth fires relative to the session lifetime.
    reauth_timing: ReauthTiming,

    /// Number of live KIP-368 re-auth tasks for this client.
    pub(super) live_reauth_tasks: Arc<AtomicUsize>,

    /// The `(min, max)` version of every API the connected broker advertises
    /// (ApiVersions, sent on every connect). A request is sent at the lower
    /// of the built-in version and the broker's maximum; empty until the
    /// first connect.
    broker_versions: Arc<std::sync::Mutex<HashMap<i16, (i16, i16)>>>,
}

/// Coordinator node id -> (address, client).
type CoordinatorConnections = HashMap<i32, (String, Arc<KafkaClient>)>;

/// A stream that can be either plain TCP or TLS-wrapped
pub(super) enum ConnectionStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl ConnectionStream {
    pub(super) async fn read_exact(&mut self, buf: &mut [u8]) -> std::io::Result<()> {
        match self {
            ConnectionStream::Plain(s) => {
                s.read_exact(buf).await?;
                Ok(())
            }
            ConnectionStream::Tls(s) => {
                s.read_exact(buf).await?;
                Ok(())
            }
        }
    }

    /// Write a whole request and flush it. TLS needs the flush: with the socket
    /// momentarily full, `write_all` can return while the last records are still
    /// in the rustls buffer, and nothing else sends them while we wait for the
    /// response.
    pub(super) async fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        match self {
            ConnectionStream::Plain(s) => {
                s.write_all(buf).await?;
                s.flush().await
            }
            ConnectionStream::Tls(s) => {
                s.write_all(buf).await?;
                s.flush().await
            }
        }
    }
}

pub(super) struct BrokerConnection {
    pub(super) stream: ConnectionStream,
    #[allow(dead_code)]
    pub(super) broker_id: i32,
    /// Distinguishes this connection from earlier and later ones in the
    /// same slot (see `KafkaClient::connection_generation`).
    pub(super) generation: u64,
    /// The KIP-368 re-auth task serving this connection, aborted when the
    /// connection is dropped or replaced.
    pub(super) reauth_task: Option<tokio::task::AbortHandle>,
}

impl BrokerConnection {
    fn new(stream: ConnectionStream, generation: u64) -> Self {
        Self {
            stream,
            broker_id: -1, // Unknown until metadata fetch
            generation,
            reauth_task: None,
        }
    }
}

impl Drop for BrokerConnection {
    fn drop(&mut self) {
        if let Some(task) = self.reauth_task.take() {
            task.abort();
        }
    }
}

impl KafkaClient {
    /// Create a new Kafka client
    pub fn new(config: KafkaConfig) -> Self {
        Self {
            config,
            connection: Arc::new(Mutex::new(None)),
            brokers: Arc::new(Mutex::new(HashMap::new())),
            topics: Arc::new(Mutex::new(HashMap::new())),
            correlation_id: Arc::new(AtomicI32::new(1)),
            coordinators: Arc::new(Mutex::new(HashMap::new())),
            connection_generation: Arc::new(AtomicU64::new(0)),
            reauth_timing: ReauthTiming::DEFAULT,
            live_reauth_tasks: Arc::new(AtomicUsize::new(0)),
            broker_versions: Arc::new(std::sync::Mutex::new(HashMap::new())),
        }
    }

    /// Override the KIP-368 re-auth timing (tests).
    #[cfg(test)]
    pub(crate) fn with_reauth_timing(mut self, timing: ReauthTiming) -> Self {
        self.reauth_timing = timing;
        self
    }

    /// Number of live KIP-368 re-auth tasks for this client.
    #[cfg(test)]
    pub(crate) fn live_reauth_tasks(&self) -> usize {
        self.live_reauth_tasks.load(Ordering::SeqCst)
    }

    /// Generation of the connection currently in the slot, if any.
    #[cfg(test)]
    pub(crate) async fn current_connection_generation(&self) -> Option<u64> {
        self.connection.lock().await.as_ref().map(|c| c.generation)
    }

    /// Next connection generation.
    fn next_generation(&self) -> u64 {
        self.connection_generation.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Fetch `max_wait_ms`, capped below the response timeout. Remote-read
    /// waits may also depend on the broker's configuration (KIP-1018).
    pub(super) fn fetch_max_wait_ms(&self) -> i32 {
        let cap = (RESPONSE_TIMEOUT_SECS * 1000 / 2) as i32;
        self.config.connection.fetch_max_wait_ms.clamp(0, cap)
    }

    pub(super) fn config_clone(&self) -> KafkaConfig {
        self.config.clone()
    }

    /// Connection to group coordinator `node_id` at `addr`, reusing the
    /// cached one while the coordinator's address is unchanged.
    pub(super) async fn coordinator_connection(
        &self,
        node_id: i32,
        addr: &str,
    ) -> Result<Arc<KafkaClient>> {
        let mut coordinators = self.coordinators.lock().await;
        if let Some((cached_addr, client)) = coordinators.get(&node_id) {
            if cached_addr == addr {
                return Ok(client.clone());
            }
        }

        let mut config = self.config.clone();
        config.bootstrap_servers = vec![addr.to_string()];
        let client = Arc::new(KafkaClient::new(config));
        client.connect().await?;
        debug!("Connected to group coordinator {} at {}", node_id, addr);
        coordinators.insert(node_id, (addr.to_string(), client.clone()));
        Ok(client)
    }

    /// Drop the cached connection to coordinator `node_id`.
    pub(super) async fn forget_coordinator_connection(&self, node_id: i32) {
        self.coordinators.lock().await.remove(&node_id);
    }

    /// Connect to the Kafka cluster
    pub async fn connect(&self) -> Result<()> {
        // Try each bootstrap server until one connects
        for server in &self.config.bootstrap_servers {
            match self.try_connect(server).await {
                Ok(stream) => {
                    let generation = self.next_generation();
                    let mut conn = self.connection.lock().await;
                    *conn = Some(BrokerConnection::new(stream, generation));
                    drop(conn);

                    // Perform SASL authentication if configured
                    if self.config.security.security_protocol == SecurityProtocol::SaslPlaintext
                        || self.config.security.security_protocol == SecurityProtocol::SaslSsl
                    {
                        self.authenticate(server, generation).await?;
                    }

                    self.negotiate_api_versions(server).await?;
                    debug!("Connected to Kafka broker: {}", server);
                    return Ok(());
                }
                Err(e) => {
                    debug!("Failed to connect to {}: {}", server, e);
                    continue;
                }
            }
        }

        Err(KafkaError::NoBrokersAvailable.into())
    }

    async fn try_connect(&self, server: &str) -> Result<ConnectionStream> {
        let tcp_stream =
            TcpStream::connect(server)
                .await
                .map_err(|e| KafkaError::ConnectionFailed {
                    broker: server.to_string(),
                    message: e.to_string(),
                })?;

        // Configure TCP socket options (keepalive, nodelay)
        self.configure_socket(&tcp_stream, server)?;

        // Wrap in TLS if using SSL or SASL_SSL
        let use_tls = matches!(
            self.config.security.security_protocol,
            SecurityProtocol::Ssl | SecurityProtocol::SaslSsl
        );

        if use_tls {
            debug!("Establishing TLS connection to {}", server);

            // Build TLS config using security settings (custom CA, mTLS support)
            let tls_config = super::tls::build_tls_config(&self.config.security)?;

            let connector = TlsConnector::from(Arc::new(tls_config));

            // Extract hostname from server address (host:port)
            let hostname = server.split(':').next().unwrap_or(server);

            let server_name = ServerName::try_from(hostname.to_string()).map_err(|e| {
                KafkaError::ConnectionFailed {
                    broker: server.to_string(),
                    message: format!("Invalid server name for TLS: {}", e),
                }
            })?;

            let tls_stream = connector
                .connect(server_name, tcp_stream)
                .await
                .map_err(|e| KafkaError::ConnectionFailed {
                    broker: server.to_string(),
                    message: format!("TLS handshake failed: {}", e),
                })?;

            debug!("TLS connection established to {}", server);
            Ok(ConnectionStream::Tls(Box::new(tls_stream)))
        } else {
            Ok(ConnectionStream::Plain(tcp_stream))
        }
    }

    /// Configure TCP socket options (keepalive, nodelay) based on connection config.
    fn configure_socket(&self, stream: &TcpStream, server: &str) -> Result<()> {
        let conn_config = &self.config.connection;

        // Get socket reference for configuration
        let sock_ref = SockRef::from(stream);

        // Enable TCP_NODELAY if configured
        if conn_config.tcp_nodelay {
            sock_ref
                .set_nodelay(true)
                .map_err(|e| KafkaError::ConnectionFailed {
                    broker: server.to_string(),
                    message: format!("Failed to set TCP_NODELAY: {}", e),
                })?;
        }

        // Configure TCP keepalive if enabled
        if conn_config.tcp_keepalive {
            let keepalive = TcpKeepalive::new()
                .with_time(Duration::from_secs(conn_config.keepalive_time_secs))
                .with_interval(Duration::from_secs(conn_config.keepalive_interval_secs));

            sock_ref
                .set_tcp_keepalive(&keepalive)
                .map_err(|e| KafkaError::ConnectionFailed {
                    broker: server.to_string(),
                    message: format!("Failed to set TCP keepalive: {}", e),
                })?;

            debug!(
                "TCP keepalive enabled for {}: time={}s, interval={}s",
                server, conn_config.keepalive_time_secs, conn_config.keepalive_interval_secs
            );
        }

        Ok(())
    }

    /// Authenticate the connection of `generation` (just placed in the
    /// slot by `connect` / `reconnect`).
    async fn authenticate(&self, broker_endpoint: &str, generation: u64) -> Result<()> {
        let security = &self.config.security;

        if let Some(factory) = security.sasl_mechanism_plugin_factory.clone() {
            // Use the endpoint that `try_connect` actually dialed. The
            // bootstrap client may skip earlier configured entries if they
            // are down; GSSAPI and MSK IAM both need the successful broker
            // host/port when constructing mechanism-specific payloads.
            let (host, port) = parse_broker_endpoint(broker_endpoint);
            let plugin = factory.build(&host, port).map_err(|e| {
                crate::Error::Authentication(format!(
                    "SASL plugin factory failed for broker {host}:{port}: {e}"
                ))
            })?;
            return self.sasl_plugin_auth(plugin, generation).await;
        }

        match security.sasl_mechanism {
            Some(SaslMechanism::Plain) => {
                self.sasl_plain_auth(
                    security.sasl_username.as_deref().unwrap_or(""),
                    security.sasl_password.as_deref().unwrap_or(""),
                )
                .await
            }
            Some(mechanism @ SaslMechanism::ScramSha256)
            | Some(mechanism @ SaslMechanism::ScramSha512) => {
                self.sasl_scram_auth(
                    security.sasl_username.as_deref().unwrap_or(""),
                    security.sasl_password.as_deref().unwrap_or(""),
                    mechanism,
                )
                .await
            }
            Some(SaslMechanism::Gssapi) => {
                // GSSAPI is only supported through the plugin-factory
                // path. If we reach here, the CLI layer did not install
                // a factory — either the binary was built without
                // `--features gssapi` or `populate_sasl_plugin` was not
                // called on the config.
                Err(crate::Error::Authentication(
                    "sasl_mechanism: GSSAPI requires a \
                     SaslMechanismPluginFactory (install via CLI built \
                     with --features gssapi)"
                        .to_string(),
                ))
            }
            Some(SaslMechanism::OAuthBearer) => {
                // OAUTHBEARER works through a plugin factory, installed
                // from the `security.oauth` binding by `oauth::install`.
                // Reaching here means nothing installed one.
                Err(crate::Error::Authentication(
                    crate::config::OAUTHBEARER_REQUIRES_PLUGIN.to_string(),
                ))
            }
            None => Ok(()), // No authentication needed
        }
    }

    /// Drive a handshake through a [`SaslMechanismPlugin`]. The client owns
    /// the wire protocol (`SaslHandshake` + repeated `SaslAuthenticate`);
    /// the plugin owns the mechanism-specific bytes.
    async fn sasl_plugin_auth(
        &self,
        plugin: super::SaslMechanismPluginHandle,
        generation: u64,
    ) -> Result<()> {
        use super::sasl::SaslAuthOutcome;
        use kafka_protocol::messages::{SaslAuthenticateRequest, SaslHandshakeRequest};

        let mechanism_name = plugin.mechanism_name().to_string();

        let handshake =
            SaslHandshakeRequest::default().with_mechanism(mechanism_name.clone().into());
        let _handshake_resp: kafka_protocol::messages::SaslHandshakeResponse =
            self.send_request(ApiKey::SaslHandshake, handshake).await?;

        let mut payload = plugin
            .initial_payload()
            .await
            .map_err(|e| crate::Error::Authentication(e.to_string()))?;

        loop {
            let req =
                SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from(payload.clone()));
            let resp: kafka_protocol::messages::SaslAuthenticateResponse =
                self.send_request(ApiKey::SaslAuthenticate, req).await?;

            if resp.error_code != 0 {
                // Let the plugin interpret the server-side error body
                // (RFC 7628 JSON or Kafka 3.5+ free-form text).
                let err_bytes: Vec<u8> = resp
                    .error_message
                    .as_ref()
                    .map(|s| s.as_bytes().to_vec())
                    .unwrap_or_default();
                return Err(crate::Error::Authentication(
                    plugin.interpret_server_error(&err_bytes).to_string(),
                ));
            }

            match plugin
                .continue_payload(&resp.auth_bytes)
                .await
                .map_err(|e| crate::Error::Authentication(e.to_string()))?
            {
                SaslAuthOutcome::Continue(next) => payload = next,
                SaslAuthOutcome::Done => {
                    debug!("SASL {} plugin authentication successful", mechanism_name);
                    if plugin.supports_reauth() {
                        self.schedule_reauth(plugin.clone(), generation, resp.session_lifetime_ms)
                            .await;
                    } else {
                        debug!(
                            "SASL {} plugin opted out of live re-authentication; \
                             connection will expire and reconnect on next RPC",
                            mechanism_name
                        );
                    }
                    return Ok(());
                }
            }
        }
    }

    /// Spawn the KIP-368 re-auth task for the connection of `generation`
    /// and bind it to that connection, which aborts it when dropped or
    /// replaced. If the slot no longer holds that connection, the task is
    /// aborted straight away.
    async fn schedule_reauth(
        &self,
        plugin: super::SaslMechanismPluginHandle,
        generation: u64,
        session_lifetime_ms: i64,
    ) {
        let ctx = ReauthContext {
            connection: Arc::downgrade(&self.connection),
            generation,
            correlation_id: self.correlation_id.clone(),
            timing: self.reauth_timing,
            live_tasks: self.live_reauth_tasks.clone(),
        };
        let Some(task) = super::sasl::reauth::spawn_reauth_task(ctx, plugin, session_lifetime_ms)
        else {
            return;
        };
        let mut slot = self.connection.lock().await;
        match slot.as_mut() {
            Some(conn) if conn.generation == generation => {
                if let Some(previous) = conn.reauth_task.replace(task) {
                    previous.abort();
                }
            }
            _ => task.abort(),
        }
    }

    async fn sasl_plain_auth(&self, username: &str, password: &str) -> Result<()> {
        use kafka_protocol::messages::{SaslAuthenticateRequest, SaslHandshakeRequest};

        // Step 1: SASL Handshake
        let handshake_request = SaslHandshakeRequest::default().with_mechanism("PLAIN".into());
        let _handshake_response: kafka_protocol::messages::SaslHandshakeResponse = self
            .send_request(ApiKey::SaslHandshake, handshake_request)
            .await?;

        // Step 2: SASL Authenticate with PLAIN mechanism
        // PLAIN format: \0username\0password
        let mut auth_bytes = Vec::new();
        auth_bytes.push(0); // authzid (empty)
        auth_bytes.extend_from_slice(username.as_bytes());
        auth_bytes.push(0);
        auth_bytes.extend_from_slice(password.as_bytes());

        let auth_request =
            SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from(auth_bytes));
        let auth_response: kafka_protocol::messages::SaslAuthenticateResponse = self
            .send_request(ApiKey::SaslAuthenticate, auth_request)
            .await?;

        if auth_response.error_code != 0 {
            return Err(crate::Error::Authentication(format!(
                "SASL authentication failed: {}",
                auth_response
                    .error_message
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| format!("error code {}", auth_response.error_code))
            )));
        }

        debug!("SASL PLAIN authentication successful");
        Ok(())
    }

    /// SCRAM-SHA-256/512 authentication using send_request (with auto-reconnect).
    async fn sasl_scram_auth(
        &self,
        username: &str,
        password: &str,
        mechanism: SaslMechanism,
    ) -> Result<()> {
        use super::scram::{ScramAlgorithm, ScramClient};
        use kafka_protocol::messages::{SaslAuthenticateRequest, SaslHandshakeRequest};

        let algorithm = ScramAlgorithm::from_mechanism(mechanism).ok_or_else(|| {
            crate::Error::Authentication(format!("Unsupported SCRAM mechanism: {:?}", mechanism))
        })?;

        // Step 1: SASL Handshake
        let handshake_request =
            SaslHandshakeRequest::default().with_mechanism(algorithm.mechanism_name().into());
        let _handshake_response: kafka_protocol::messages::SaslHandshakeResponse = self
            .send_request(ApiKey::SaslHandshake, handshake_request)
            .await?;

        // Step 2: Client-first message
        let mut scram_client = ScramClient::new(algorithm, username, password)?;
        let client_first = scram_client.client_first_message();

        let auth_request =
            SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from(client_first));
        let server_first_response: kafka_protocol::messages::SaslAuthenticateResponse = self
            .send_request(ApiKey::SaslAuthenticate, auth_request)
            .await?;

        if server_first_response.error_code != 0 {
            return Err(crate::Error::Authentication(format!(
                "SCRAM handshake failed: {}",
                server_first_response
                    .error_message
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| format!("error code {}", server_first_response.error_code))
            )));
        }

        // Step 3: Process server-first, send client-final
        let client_final = scram_client.process_server_first(&server_first_response.auth_bytes)?;

        let auth_request =
            SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from(client_final));
        let server_final_response: kafka_protocol::messages::SaslAuthenticateResponse = self
            .send_request(ApiKey::SaslAuthenticate, auth_request)
            .await?;

        if server_final_response.error_code != 0 {
            return Err(crate::Error::Authentication(format!(
                "SCRAM authentication failed: {}",
                server_final_response
                    .error_message
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| {
                        format!("error code {}", server_final_response.error_code)
                    })
            )));
        }

        // Step 4: Verify server signature
        scram_client.process_server_final(&server_final_response.auth_bytes)?;

        debug!(
            "SASL {} authentication successful",
            algorithm.mechanism_name()
        );
        Ok(())
    }

    /// Send a request and receive a response.
    ///
    /// On connection errors (connection reset/aborted, broken pipe, EOF,
    /// timeouts — see [`super::connection_error`]), automatically reconnects
    /// and retries once. This handles TCP connections dropped by cloud Kafka
    /// providers during idle periods and by Windows Winsock (issue #146).
    ///
    /// Note: Reconnection with retry is skipped for SASL auth requests to avoid
    /// infinite recursion (connect -> authenticate -> send_request -> reconnect -> connect...).
    pub async fn send_request<Req, Resp>(&self, api_key: ApiKey, request: Req) -> Result<Resp>
    where
        Req: Encodable + Default,
        Resp: Decodable + Default,
    {
        let buf = self.encode_request(api_key, &request)?;

        // Skip reconnect retry for authentication requests to avoid recursion
        let can_retry = !matches!(api_key, ApiKey::SaslHandshake | ApiKey::SaslAuthenticate);

        // First attempt
        match self.send_raw_request::<Resp>(api_key, &buf).await {
            Ok(response) => Ok(response),
            Err(e) if can_retry && Self::is_connection_error(&e) => {
                warn!(
                    "Connection error on {:?} request, reconnecting and retrying: {}",
                    api_key, e
                );
                // Reconnect (full connect + authenticate)
                self.reconnect().await?;
                // Retry once with fresh connection
                self.send_raw_request::<Resp>(api_key, &buf).await
            }
            Err(e) => Err(e),
        }
    }

    /// Public wrapper for integration tests that verify timeout classification.
    pub fn is_connection_error_pub(error: &crate::Error) -> bool {
        Self::is_connection_error(error)
    }

    /// Check if an error is a connection-level error that warrants reconnection.
    ///
    /// Delegates to [`super::connection_error::is_connection_error`], which
    /// classifies by `io::ErrorKind` / OS error code rather than message text
    /// (issue #146).
    fn is_connection_error(error: &crate::Error) -> bool {
        super::connection_error::is_connection_error(error)
    }

    /// Reconnect to the Kafka cluster, dropping the existing connection.
    ///
    /// This re-establishes the TCP (and TLS) connection and performs SASL
    /// authentication directly (without going through send_request) to
    /// avoid async recursion.
    pub(super) async fn reconnect(&self) -> Result<()> {
        {
            let mut conn = self.connection.lock().await;
            *conn = None; // Drop the old connection (and abort its re-auth task)
        }

        // Re-establish TCP/TLS connection
        for server in &self.config.bootstrap_servers {
            match self.try_connect(server).await {
                Ok(stream) => {
                    let generation = self.next_generation();
                    let mut conn = self.connection.lock().await;
                    *conn = Some(BrokerConnection::new(stream, generation));
                    drop(conn);

                    // Re-authenticate if needed. `authenticate` routes through
                    // `send_request`, but `can_retry` is false for
                    // SaslHandshake/SaslAuthenticate (see `send_request`),
                    // so no runtime recursion into `reconnect` is possible.
                    // The `Box::pin` indirection is only there to satisfy
                    // the compiler's static recursion check.
                    if self.config.security.security_protocol == SecurityProtocol::SaslPlaintext
                        || self.config.security.security_protocol == SecurityProtocol::SaslSsl
                    {
                        Box::pin(self.authenticate(server, generation)).await?;
                    }

                    self.negotiate_api_versions(server).await?;
                    debug!("Reconnected to Kafka broker: {}", server);
                    return Ok(());
                }
                Err(e) => {
                    debug!("Failed to reconnect to {}: {}", server, e);
                    continue;
                }
            }
        }

        Err(KafkaError::NoBrokersAvailable.into())
    }

    /// Encode a request into a wire-format buffer.
    fn encode_request<Req: Encodable + Default>(
        &self,
        api_key: ApiKey,
        request: &Req,
    ) -> Result<Bytes> {
        encode_kafka_request(
            &self.correlation_id,
            api_key,
            self.get_api_version(api_key),
            request,
        )
    }

    /// Send an already-encoded request and read/decode the response.
    async fn send_raw_request<Resp>(&self, api_key: ApiKey, buf: &[u8]) -> Result<Resp>
    where
        Resp: Decodable + Default,
    {
        let api_version = self.get_api_version(api_key);
        // Keep requests serialized, but own the socket while doing I/O. If
        // this future is dropped during write_all/read_exact, dropping the
        // connection closes the partially consumed stream and aborts re-auth.
        // A cancelled waiter has not taken the connection and cannot affect it.
        let mut slot = self.connection.lock().await;
        let mut conn = slot.take().ok_or_else(|| KafkaError::ConnectionIo {
            operation: "send request".to_string(),
            kind: std::io::ErrorKind::NotConnected,
            raw_os_error: None,
            message: "Not connected".to_string(),
        })?;

        let result = send_rpc_on_stream(&mut conn.stream, api_key, api_version, buf).await;
        if result.is_ok() {
            *slot = Some(conn);
        }
        result
    }

    /// Get the API version to use for a given API key
    /// The Produce API version this client sends: `connection.produce_api_version`
    /// when set, otherwise the built-in default.
    pub(crate) fn produce_api_version(&self) -> i16 {
        self.get_api_version(ApiKey::Produce)
    }

    /// Ask the broker which versions it takes (ApiVersions)
    /// and remember the maximum of every API, so no request is sent above it.
    /// Called on every connect and reconnect, after SASL. A broker answering
    /// with an error code keeps the built-in versions.
    async fn negotiate_api_versions(&self, server: &str) -> Result<()> {
        use kafka_protocol::messages::{ApiVersionsRequest, ApiVersionsResponse};
        let request = ApiVersionsRequest::default()
            .with_client_software_name(StrBytes::from_static_str("kafka-backup"))
            .with_client_software_version(StrBytes::from_static_str(env!("CARGO_PKG_VERSION")));
        let buf = self.encode_request(ApiKey::ApiVersions, &request)?;
        let response = self
            .send_raw_request::<ApiVersionsResponse>(ApiKey::ApiVersions, &buf)
            .await?;
        if response.error_code != 0 {
            warn!(
                "ApiVersions on {} returned error code {}; using the built-in request versions",
                server, response.error_code
            );
            return Ok(());
        }
        let advertised: HashMap<i16, (i16, i16)> = response
            .api_keys
            .iter()
            .map(|api| (api.api_key, (api.min_version, api.max_version)))
            .collect();
        // The built-in version is the highest this client speaks. A broker
        // whose minimum is above it shares no version with the client: the
        // request cannot work, and the broker answers it by closing the
        // connection. Say so here, where the cause is known.
        for api_key in NEGOTIATED_APIS {
            let builtin = self.builtin_api_version(api_key);
            if let Some(&(min, max)) = advertised.get(&(api_key as i16)) {
                if builtin < min {
                    warn!(
                        "Broker {} takes {:?} v{}..v{} and this client sends at most v{}: \
                         no common version, {:?} requests to it will fail",
                        server, api_key, min, max, builtin, api_key
                    );
                }
            }
        }
        *self
            .broker_versions
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = advertised;
        debug!(
            "Broker {} API versions negotiated: Produce v{}, Fetch v{}, Metadata v{}",
            server,
            self.get_api_version(ApiKey::Produce),
            self.get_api_version(ApiKey::Fetch),
            self.get_api_version(ApiKey::Metadata)
        );
        Ok(())
    }

    fn get_api_version(&self, api_key: ApiKey) -> i16 {
        // An explicit connection.produce_api_version wins;
        // ApiVersions itself is never lowered.
        if matches!(api_key, ApiKey::ApiVersions)
            || (matches!(api_key, ApiKey::Produce)
                && self.config.connection.produce_api_version.is_some())
        {
            return self.builtin_api_version(api_key);
        }
        let builtin = self.builtin_api_version(api_key);
        let advertised = self
            .broker_versions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(api_key as i16))
            .copied();
        negotiated_version(builtin, advertised)
    }

    /// The highest version of `api_key` this client speaks.
    fn builtin_api_version(&self, api_key: ApiKey) -> i16 {
        // Use reasonable default versions that are widely supported
        match api_key {
            // V12 returns the topic ID (v10+).
            ApiKey::Metadata => 12,
            ApiKey::Fetch => 11,
            ApiKey::Produce => self.config.connection.produce_api_version.unwrap_or(8),
            ApiKey::SaslHandshake => 1,
            ApiKey::SaslAuthenticate => 2,
            ApiKey::ApiVersions => 3,
            ApiKey::ListOffsets => 5,
            ApiKey::CreateTopics => 5, // v5 supported since Kafka 2.4
            ApiKey::FindCoordinator => 2,
            ApiKey::OffsetFetch => 5,
            ApiKey::OffsetCommit => 5,
            ApiKey::ListGroups => 2,
            ApiKey::DeleteRecords => 1,
            ApiKey::DescribeConfigs => 1,
            ApiKey::IncrementalAlterConfigs => 1,
            ApiKey::DescribeAcls => 1,
            ApiKey::CreateAcls => 1,
            ApiKey::DeleteAcls => 1,
            // Producer identity (KIP-98). InitProducerId v3 (Kafka 2.5+)
            // carries the current producer id and epoch so an idempotent
            // producer can bump its epoch (KIP-360). FindCoordinator v2
            // above already takes key_type 1 (transaction coordinator).
            ApiKey::InitProducerId => 3,
            ApiKey::AddPartitionsToTxn => 1,
            ApiKey::EndTxn => 1,
            _ => 0,
        }
    }

    /// Fetch cluster metadata
    pub async fn fetch_metadata(&self, topics: Option<&[String]>) -> Result<Vec<TopicMetadata>> {
        super::metadata::fetch_metadata(self, topics).await
    }

    /// Get metadata for a specific topic
    pub async fn get_topic_metadata(&self, topic: &str) -> Result<TopicMetadata> {
        let topics = self.fetch_metadata(Some(&[topic.to_string()])).await?;
        topics
            .into_iter()
            .find(|t| t.name == topic)
            .ok_or_else(|| KafkaError::TopicNotExists(topic.to_string()).into())
    }

    /// Fetch records from a topic/partition at the given transaction
    /// isolation level (see [`super::fetch::fetch`]).
    pub async fn fetch(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        max_bytes: i32,
        isolation: IsolationLevel,
    ) -> Result<FetchResponse> {
        super::fetch::fetch(self, topic, partition, offset, max_bytes, isolation).await
    }

    /// Get the earliest and latest offsets for a partition. "Latest" is the
    /// last stable offset under [`IsolationLevel::ReadCommitted`] and the
    /// high watermark under [`IsolationLevel::ReadUncommitted`].
    pub async fn get_offsets(
        &self,
        topic: &str,
        partition: i32,
        isolation: IsolationLevel,
    ) -> Result<(i64, i64)> {
        super::fetch::get_offsets(self, topic, partition, isolation).await
    }

    /// Produce records to a topic/partition
    pub async fn produce(
        &self,
        topic: &str,
        partition: i32,
        records: Vec<crate::manifest::BackupRecord>,
        acks: i16,
        timeout_ms: i32,
    ) -> Result<ProduceResponse> {
        super::produce::produce(self, topic, partition, records, acks, timeout_ms).await
    }

    /// Create topics in the Kafka cluster
    pub async fn create_topics(
        &self,
        topics: Vec<super::TopicToCreate>,
        timeout_ms: i32,
    ) -> Result<Vec<super::CreateTopicResult>> {
        super::admin::create_topics(self, topics, timeout_ms).await
    }

    /// Get cached broker metadata
    #[allow(dead_code)]
    pub async fn get_broker(&self, broker_id: i32) -> Option<BrokerMetadata> {
        let brokers = self.brokers.lock().await;
        brokers.get(&broker_id).cloned()
    }

    /// Update broker cache
    pub async fn update_brokers(&self, brokers: Vec<BrokerMetadata>) {
        let mut cache = self.brokers.lock().await;
        for broker in brokers {
            cache.insert(broker.node_id, broker);
        }
    }
}

/// Encode a Kafka request (header + body + length prefix) against a shared
/// correlation counter. Pulled out of `KafkaClient` so the KIP-368 re-auth
/// task in `sasl::reauth` can produce wire-compatible frames without
/// depending on an `&KafkaClient`.
pub(super) fn encode_kafka_request<Req: Encodable + Default>(
    correlation_id: &AtomicI32,
    api_key: ApiKey,
    api_version: i16,
    request: &Req,
) -> Result<Bytes> {
    let correlation_id = correlation_id.fetch_add(1, Ordering::SeqCst);

    let header = RequestHeader::default()
        .with_request_api_key(api_key as i16)
        .with_request_api_version(api_version)
        .with_correlation_id(correlation_id)
        .with_client_id(Some(StrBytes::from_static_str("kafka-backup")));

    let header_version = api_key.request_header_version(api_version);
    let mut buf = BytesMut::new();
    buf.put_i32(0);

    header
        .encode(&mut buf, header_version)
        .map_err(|e| KafkaError::Protocol(format!("Failed to encode header: {:?}", e)))?;
    request
        .encode(&mut buf, api_version)
        .map_err(|e| KafkaError::Protocol(format!("Failed to encode request: {:?}", e)))?;

    let len = (buf.len() - 4) as i32;
    buf[0..4].copy_from_slice(&len.to_be_bytes());

    trace!(
        "Sending request: api_key={:?}, api_version={}, correlation_id={}, len={}",
        api_key,
        api_version,
        correlation_id,
        len
    );

    Ok(buf.freeze())
}

/// Write an already-encoded frame to `stream`, read the response, and
/// decode it. Counterpart to [`encode_kafka_request`] for use by the
/// re-auth scheduler.
pub(super) async fn send_rpc_on_stream<Resp>(
    stream: &mut ConnectionStream,
    api_key: ApiKey,
    api_version: i16,
    buf: &[u8],
) -> Result<Resp>
where
    Resp: Decodable + Default,
{
    // I/O failures keep their `io::ErrorKind` / OS code (issue #146) so the
    // reconnect path can classify them without parsing localized OS text.
    timeout(
        Duration::from_secs(WRITE_TIMEOUT_SECS),
        stream.write_all(buf),
    )
    .await
    .map_err(|_| {
        request_timeout_error(
            "send request",
            format!(
                "Request timed out after {}s sending to broker",
                WRITE_TIMEOUT_SECS
            ),
        )
    })?
    .map_err(|e| connection_io_error("send request", &e))?;

    let mut len_buf = [0u8; 4];
    timeout(
        Duration::from_secs(RESPONSE_TIMEOUT_SECS),
        stream.read_exact(&mut len_buf),
    )
    .await
    .map_err(|_| {
        request_timeout_error(
            "read response length",
            format!(
                "Request timed out after {}s waiting for broker response",
                RESPONSE_TIMEOUT_SECS
            ),
        )
    })?
    .map_err(|e| connection_io_error("read response length", &e))?;
    let response_len = i32::from_be_bytes(len_buf) as usize;

    trace!("Receiving response: len={}", response_len);

    let mut response_buf = vec![0u8; response_len];
    timeout(
        Duration::from_secs(RESPONSE_TIMEOUT_SECS),
        stream.read_exact(&mut response_buf),
    )
    .await
    .map_err(|_| {
        request_timeout_error(
            "read response body",
            format!(
                "Response body read timed out after {}s",
                RESPONSE_TIMEOUT_SECS
            ),
        )
    })?
    .map_err(|e| connection_io_error("read response body", &e))?;

    let mut response_bytes = Bytes::from(response_buf);
    let response_header_version = api_key.response_header_version(api_version);
    let _response_header = ResponseHeader::decode(&mut response_bytes, response_header_version)
        .map_err(|e| KafkaError::Protocol(format!("Failed to decode response header: {:?}", e)))?;

    let response = Resp::decode(&mut response_bytes, api_version)
        .map_err(|e| KafkaError::Protocol(format!("Failed to decode response: {:?}", e)))?;

    Ok(response)
}

/// Split a bootstrap entry into `(host, port)`. Accepts `host:port`,
/// bare `host` (defaults to 9092, the Kafka convention), and IPv6
/// literals in the `[::1]:9092` form.
///
/// Used by [`KafkaClient::authenticate`] to feed the broker endpoint
/// into a [`crate::kafka::SaslMechanismPluginFactory`].
pub(super) fn parse_broker_endpoint(entry: &str) -> (String, u16) {
    const DEFAULT_PORT: u16 = 9092;

    // IPv6 literal: `[::1]:9092` or bare `[::1]`.
    if let Some(rest) = entry.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            let host = rest[..end].to_string();
            let after = &rest[end + 1..];
            let port = after
                .strip_prefix(':')
                .and_then(|p| p.parse::<u16>().ok())
                .unwrap_or(DEFAULT_PORT);
            return (host, port);
        }
    }

    match entry.rsplit_once(':') {
        Some((host, port_str)) => {
            let port = port_str.parse::<u16>().unwrap_or(DEFAULT_PORT);
            (host.to_string(), port)
        }
        None => (entry.to_string(), DEFAULT_PORT),
    }
}

/// The APIs whose version range is checked against the broker's on connect.
const NEGOTIATED_APIS: [ApiKey; 8] = [
    ApiKey::Produce,
    ApiKey::Fetch,
    ApiKey::ListOffsets,
    ApiKey::Metadata,
    ApiKey::OffsetCommit,
    ApiKey::OffsetFetch,
    ApiKey::FindCoordinator,
    ApiKey::CreateTopics,
];

/// The version to send for an API this client speaks up to `builtin`, given
/// the `(min, max)` the broker advertises for it: the highest version both
/// sides have.
///
/// With no common version (the broker's minimum is above `builtin`) and for
/// an API the broker does not list, the built-in version is sent as it was
/// before negotiation existed: there is no version that would work, and the
/// broker's answer to this one names the problem.
fn negotiated_version(builtin: i16, advertised: Option<(i16, i16)>) -> i16 {
    match advertised {
        Some((min, max)) if builtin.min(max) >= min => builtin.min(max),
        _ => builtin,
    }
}

#[cfg(test)]
mod tests {
    /// A TLS write can return with its last records still in the rustls
    /// buffer when the socket is momentarily full. Nothing sends them until
    /// the next flush, so without one the broker waits for the rest of the
    /// request while the client waits for the response.
    #[tokio::test]
    async fn write_all_delivers_every_byte_over_tls() {
        use rustls::pki_types::{PrivateKeyDer, ServerName};
        use std::sync::Arc;
        use tokio::net::TcpListener;

        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let cert_der = cert.cert.der().clone();
        let key = PrivateKeyDer::try_from(cert.key_pair.serialize_der()).unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());

        let server_config = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der.clone()], key)
            .unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert_der).unwrap();
        let client_config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_config));

        // Completes the handshake and then reads nothing, so the socket fills up.
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let _tls = acceptor.accept(tcp).await.unwrap();
            let _ = released.await;
        });

        let tcp = TcpStream::connect(addr).await.unwrap();
        let tls = tokio_rustls::TlsConnector::from(Arc::new(client_config))
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        let mut stream = ConnectionStream::Tls(Box::new(tls));

        // Write until the socket is full. A write that reports success must
        // have left nothing behind; the one that cannot blocks instead.
        let chunk = vec![7u8; 1024];
        let mut blocked = false;
        for _ in 0..1_000_000 {
            if timeout(Duration::from_millis(200), stream.write_all(&chunk))
                .await
                .is_err()
            {
                blocked = true;
                break;
            }
            let ConnectionStream::Tls(tls) = &stream else {
                unreachable!()
            };
            assert!(
                !tls.get_ref().1.wants_write(),
                "write_all returned with request bytes still in the TLS buffer"
            );
        }
        assert!(blocked, "the socket never filled up");

        let _ = release.send(());
        server.await.unwrap();
    }

    use super::*;
    use crate::config::ConnectionConfig;
    use std::net::TcpListener;

    fn client_with_produce_version(produce_api_version: Option<i16>) -> KafkaClient {
        KafkaClient::new(KafkaConfig {
            bootstrap_servers: vec!["localhost:9092".to_string()],
            security: Default::default(),
            topics: Default::default(),
            connection: ConnectionConfig {
                produce_api_version,
                ..Default::default()
            },
        })
    }

    // A deadline may interrupt read_exact in the middle of a Kafka frame.
    // The stream must be closed, while a caller cancelled waiting for the
    // connection mutex must leave the request that owns it alone.
    async fn connected_pair() -> (KafkaClient, tokio::net::TcpStream, tokio::net::TcpListener) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = KafkaClient::new(
            serde_json::from_value(serde_json::json!({
                "bootstrap_servers": [addr.to_string()]
            }))
            .unwrap(),
        );
        let tcp = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        *client.connection.lock().await =
            Some(BrokerConnection::new(ConnectionStream::Plain(tcp), 1));
        (client, server, listener)
    }

    fn versions_response() -> Vec<u8> {
        use bytes::{BufMut, BytesMut};
        use kafka_protocol::messages::ApiVersionsResponse;
        let mut body = BytesMut::new();
        ResponseHeader::default().encode(&mut body, 0).unwrap();
        ApiVersionsResponse::default().encode(&mut body, 3).unwrap();
        let mut frame = BytesMut::new();
        frame.put_i32(body.len() as i32);
        frame.extend_from_slice(&body);
        frame.to_vec()
    }

    #[tokio::test]
    async fn cancelled_partial_response_discards_connection() {
        use kafka_protocol::messages::{ApiVersionsRequest, ApiVersionsResponse};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (client, mut server, listener) = connected_pair().await;
        // Send a complete response length but only half its body.
        let frame = versions_response();
        server.write_all(&frame[..6]).await.unwrap();
        let request = client
            .encode_request(ApiKey::ApiVersions, &ApiVersionsRequest::default())
            .unwrap();
        assert!(timeout(
            Duration::from_millis(50),
            client.send_raw_request::<ApiVersionsResponse>(ApiKey::ApiVersions, &request)
        )
        .await
        .is_err());
        assert!(
            client.connection.lock().await.is_none(),
            "partial frame must never be reused"
        );
        let mut received = Vec::new();
        timeout(Duration::from_secs(1), server.read_to_end(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            received, request,
            "cancelled RPC closed the socket after its request"
        );

        // The public request path reconnects, then decodes a fresh response.
        // The reconnect negotiates versions first, so
        // the broker answers that ApiVersions and then the retried request.
        let broker = tokio::spawn(async move {
            let (mut server, _) = listener.accept().await.unwrap();
            server.write_all(&frame).await.unwrap();
            server.write_all(&frame).await.unwrap();
            server
        });
        client
            .send_request::<ApiVersionsRequest, ApiVersionsResponse>(
                ApiKey::ApiVersions,
                ApiVersionsRequest::default(),
            )
            .await
            .unwrap();
        let _server = broker.await.unwrap();
        assert!(client.connection.lock().await.is_some());
    }

    #[tokio::test]
    async fn cancelled_mutex_waiter_preserves_active_connection() {
        use kafka_protocol::messages::{ApiVersionsRequest, ApiVersionsResponse};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (client, mut server, _listener) = connected_pair().await;
        let client = std::sync::Arc::new(client);
        let request = client
            .encode_request(ApiKey::ApiVersions, &ApiVersionsRequest::default())
            .unwrap();
        let active = {
            let client = client.clone();
            let request = request.clone();
            tokio::spawn(async move {
                client
                    .send_raw_request::<ApiVersionsResponse>(ApiKey::ApiVersions, &request)
                    .await
            })
        };
        let mut received = vec![0; request.len()];
        server.read_exact(&mut received).await.unwrap();
        assert!(timeout(
            Duration::from_millis(50),
            client.send_raw_request::<ApiVersionsResponse>(ApiKey::ApiVersions, &request)
        )
        .await
        .is_err());
        server.write_all(&versions_response()).await.unwrap();
        timeout(Duration::from_secs(1), active)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(client.connection.lock().await.is_some());
    }

    /// A broker that advertises Produce 0..7 (Redpanda)
    /// gets Produce v7; the other APIs keep their built-in version when the
    /// broker takes it, and an explicit produce_api_version still wins.
    #[tokio::test]
    async fn api_versions_lower_requests_to_the_broker_maximum() {
        use bytes::{BufMut, BytesMut};
        use kafka_protocol::messages::api_versions_response::ApiVersion;
        use kafka_protocol::messages::ApiVersionsResponse;
        use tokio::io::AsyncWriteExt;

        let mut body = BytesMut::new();
        ResponseHeader::default().encode(&mut body, 0).unwrap();
        ApiVersionsResponse::default()
            .with_api_keys(vec![
                ApiVersion::default().with_api_key(0).with_max_version(7),
                ApiVersion::default()
                    .with_api_key(1)
                    .with_min_version(4)
                    .with_max_version(13),
                ApiVersion::default().with_api_key(2).with_max_version(6),
                ApiVersion::default().with_api_key(3).with_max_version(12),
            ])
            .encode(&mut body, 3)
            .unwrap();
        let mut frame = BytesMut::new();
        frame.put_i32(body.len() as i32);
        frame.extend_from_slice(&body);

        let (client, mut server, _listener) = connected_pair().await;
        assert_eq!(client.get_api_version(ApiKey::Produce), 8);
        server.write_all(&frame).await.unwrap();
        client.negotiate_api_versions("test").await.unwrap();
        assert_eq!(client.produce_api_version(), 7);
        assert_eq!(client.get_api_version(ApiKey::Fetch), 11);
        assert_eq!(client.get_api_version(ApiKey::ListOffsets), 5);
        assert_eq!(client.get_api_version(ApiKey::Metadata), 12);
        assert_eq!(client.get_api_version(ApiKey::ApiVersions), 3);
        assert!(client.connection.lock().await.is_some());

        let pinned = client_with_produce_version(Some(8));
        *pinned.broker_versions.lock().unwrap() = HashMap::from([(0, (0, 7))]);
        assert_eq!(pinned.produce_api_version(), 8);
    }

    #[test]
    fn the_version_sent_is_the_highest_both_sides_have() {
        // Redpanda 24.2 and 25.1: Produce 0..7, Metadata 0..8, ListOffsets 0..4.
        assert_eq!(negotiated_version(8, Some((0, 7))), 7);
        assert_eq!(negotiated_version(12, Some((0, 8))), 8);
        assert_eq!(negotiated_version(5, Some((0, 4))), 4);
        // A broker ahead of the client: the client's own maximum.
        assert_eq!(negotiated_version(11, Some((4, 16))), 11);
        assert_eq!(negotiated_version(8, Some((8, 8))), 8);
        // No common version, or an API the broker does not list: unchanged,
        // never a version below the broker's minimum or above the client's.
        assert_eq!(negotiated_version(3, Some((4, 16))), 3);
        assert_eq!(negotiated_version(8, None), 8);
    }

    #[test]
    fn produce_version_is_8_unless_overridden() {
        let default = client_with_produce_version(None);
        assert_eq!(default.get_api_version(ApiKey::Produce), 8);

        let overridden = client_with_produce_version(Some(7));
        assert_eq!(overridden.get_api_version(ApiKey::Produce), 7);
        // Only Produce follows the setting.
        assert_eq!(overridden.get_api_version(ApiKey::Fetch), 11);
    }

    #[test]
    fn produce_request_header_and_encoding_follow_the_override() {
        use kafka_protocol::messages::ProduceRequest;

        // A broker reads the version from bytes 2-3 of the request.
        let client = client_with_produce_version(Some(7));
        let frame = client
            .encode_request(ApiKey::Produce, &ProduceRequest::default())
            .unwrap();
        assert_eq!(i16::from_be_bytes([frame[6], frame[7]]), 7);
    }

    #[test]
    fn parse_broker_endpoint_host_port() {
        let (host, port) = parse_broker_endpoint("kafka.example.com:9093");
        assert_eq!(host, "kafka.example.com");
        assert_eq!(port, 9093);
    }

    #[test]
    fn parse_broker_endpoint_bare_host_defaults_port() {
        let (host, port) = parse_broker_endpoint("kafka.example.com");
        assert_eq!(host, "kafka.example.com");
        assert_eq!(port, 9092);
    }

    #[test]
    fn parse_broker_endpoint_ipv6_with_port() {
        let (host, port) = parse_broker_endpoint("[::1]:9094");
        assert_eq!(host, "::1");
        assert_eq!(port, 9094);
    }

    #[test]
    fn parse_broker_endpoint_ipv6_without_port() {
        let (host, port) = parse_broker_endpoint("[::1]");
        assert_eq!(host, "::1");
        assert_eq!(port, 9092);
    }

    #[test]
    fn parse_broker_endpoint_malformed_port_falls_back_to_default() {
        // "host:not-a-port" — we recover rather than panic, and let the
        // connect step surface the real failure if the entry is bad.
        let (host, port) = parse_broker_endpoint("kafka.example.com:abc");
        assert_eq!(host, "kafka.example.com");
        assert_eq!(port, 9092);
    }

    /// Test that TCP keepalive settings are actually applied to the socket.
    /// This creates a real TCP connection and verifies the socket options.
    #[tokio::test]
    async fn test_tcp_keepalive_is_applied() {
        // Start a local TCP listener
        let listener = TcpListener::bind("127.0.0.1:0").expect("Failed to bind listener");
        let addr = listener.local_addr().expect("Failed to get local addr");

        // Connect to the listener
        let tcp_stream = TcpStream::connect(addr).await.expect("Failed to connect");

        // Create a KafkaConfig with TCP keepalive enabled
        let config = KafkaConfig {
            bootstrap_servers: vec![addr.to_string()],
            security: Default::default(),
            topics: Default::default(),
            connection: ConnectionConfig {
                tcp_keepalive: true,
                keepalive_time_secs: 60,
                keepalive_interval_secs: 20,
                tcp_nodelay: true,
                ..Default::default()
            },
        };

        let client = KafkaClient::new(config);

        // Apply socket configuration
        client
            .configure_socket(&tcp_stream, &addr.to_string())
            .expect("Failed to configure socket");

        // Verify the settings were applied using socket2
        let sock_ref = SockRef::from(&tcp_stream);

        // Check TCP_NODELAY is set
        let nodelay = sock_ref.nodelay().expect("Failed to get nodelay");
        assert!(nodelay, "TCP_NODELAY should be enabled");

        // Check keepalive is enabled
        // Note: socket2 doesn't have a direct getter for keepalive enabled,
        // but we can verify the keepalive settings were set without error.
        // On macOS, we can check the keepalive time.
        #[cfg(any(target_os = "macos", target_os = "ios"))]
        {
            let keepalive_time = sock_ref
                .keepalive_time()
                .expect("Failed to get keepalive time");
            assert_eq!(
                keepalive_time,
                Duration::from_secs(60),
                "Keepalive time should be 60 seconds"
            );
        }

        // On Linux, we can check both time and interval
        #[cfg(target_os = "linux")]
        {
            let keepalive_time = sock_ref
                .keepalive_time()
                .expect("Failed to get keepalive time");
            assert_eq!(
                keepalive_time,
                Duration::from_secs(60),
                "Keepalive time should be 60 seconds"
            );

            let keepalive_interval = sock_ref
                .keepalive_interval()
                .expect("Failed to get keepalive interval");
            assert_eq!(
                keepalive_interval,
                Duration::from_secs(20),
                "Keepalive interval should be 20 seconds"
            );
        }

        println!("TCP keepalive settings verified successfully!");
    }

    /// Test that TCP keepalive can be disabled via configuration.
    #[tokio::test]
    async fn test_tcp_keepalive_disabled() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("Failed to bind listener");
        let addr = listener.local_addr().expect("Failed to get local addr");

        let tcp_stream = TcpStream::connect(addr).await.expect("Failed to connect");

        // Create a KafkaConfig with TCP keepalive DISABLED
        let config = KafkaConfig {
            bootstrap_servers: vec![addr.to_string()],
            security: Default::default(),
            topics: Default::default(),
            connection: ConnectionConfig {
                tcp_keepalive: false,
                keepalive_time_secs: 60,
                keepalive_interval_secs: 20,
                tcp_nodelay: false,
                ..Default::default()
            },
        };

        let client = KafkaClient::new(config);

        // Apply socket configuration - should succeed even with keepalive disabled
        client
            .configure_socket(&tcp_stream, &addr.to_string())
            .expect("Failed to configure socket");

        // Verify TCP_NODELAY is NOT set
        let sock_ref = SockRef::from(&tcp_stream);
        let nodelay = sock_ref.nodelay().expect("Failed to get nodelay");
        assert!(!nodelay, "TCP_NODELAY should be disabled");

        println!("TCP keepalive disabled configuration verified!");
    }

    /// Test custom keepalive values
    #[tokio::test]
    async fn test_tcp_keepalive_custom_values() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("Failed to bind listener");
        let addr = listener.local_addr().expect("Failed to get local addr");

        let tcp_stream = TcpStream::connect(addr).await.expect("Failed to connect");

        // Create a KafkaConfig with custom keepalive values
        let config = KafkaConfig {
            bootstrap_servers: vec![addr.to_string()],
            security: Default::default(),
            topics: Default::default(),
            connection: ConnectionConfig {
                tcp_keepalive: true,
                keepalive_time_secs: 30,     // Custom: 30 seconds
                keepalive_interval_secs: 10, // Custom: 10 seconds
                tcp_nodelay: true,
                ..Default::default()
            },
        };

        let client = KafkaClient::new(config);
        client
            .configure_socket(&tcp_stream, &addr.to_string())
            .expect("Failed to configure socket");

        let sock_ref = SockRef::from(&tcp_stream);

        #[cfg(any(target_os = "macos", target_os = "ios", target_os = "linux"))]
        {
            let keepalive_time = sock_ref
                .keepalive_time()
                .expect("Failed to get keepalive time");
            assert_eq!(
                keepalive_time,
                Duration::from_secs(30),
                "Custom keepalive time should be 30 seconds"
            );
        }

        #[cfg(target_os = "linux")]
        {
            let keepalive_interval = sock_ref
                .keepalive_interval()
                .expect("Failed to get keepalive interval");
            assert_eq!(
                keepalive_interval,
                Duration::from_secs(10),
                "Custom keepalive interval should be 10 seconds"
            );
        }

        println!("Custom TCP keepalive values verified!");
    }
}
