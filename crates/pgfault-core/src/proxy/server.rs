use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicI32, Ordering},
        Arc,
    },
};

use tokio::net::TcpListener;
use tracing::{info, warn};

use crate::chaos::engine::ChaosEngine;
use crate::control::{self, ControlState};
use crate::proxy::{
    auth::credentials::CredentialStore, backend::registry::Registry, buffer_pool::MultiBufferPool,
    config::Config, conn::Conn, conn_registry::ConnRegistry, tls::FrontendTls,
};
use crate::relay::RelayConfig;
use crate::session::SessionRegistry;

pub struct ServerConfig {
    pub bind: SocketAddr,
    pub config: Arc<Config>,
    pub credentials: CredentialStore,
    pub frontend_tls: Option<FrontendTls>,
    pub pool_min: usize,
    pub pool_max: usize,
}

pub struct ServerState {
    config: Arc<Config>,
    relay_config: Arc<RelayConfig>,
    credentials: Arc<CredentialStore>,
    frontend_tls: Option<FrontendTls>,
    pool: Arc<MultiBufferPool>,
    backends: Registry,
    connections: ConnRegistry,
    next_id: AtomicI32,
    pub(crate) engine: Arc<ChaosEngine>,
    pub(crate) sessions: Arc<SessionRegistry>,
}

impl ServerState {
    #[must_use = "a server state without checking this Result is unused"]
    pub fn new(config: ServerConfig) -> anyhow::Result<Self> {
        let relay_config = Arc::new(RelayConfig::from_config(&config.config)?);
        let connections = ConnRegistry::new(config.config.limits.max_connections);
        let engine = ChaosEngine::empty(0);
        engine.set_always_frame(config.config.control.enabled);

        Ok(Self {
            config: config.config,
            relay_config,
            credentials: Arc::new(config.credentials),
            frontend_tls: config.frontend_tls,
            pool: MultiBufferPool::new(config.pool_min, config.pool_max, 16),
            backends: Registry::new(),
            connections,
            next_id: AtomicI32::new(1),
            engine,
            sessions: SessionRegistry::new(),
        })
    }
}

pub async fn run_server(config: ServerConfig) -> anyhow::Result<()> {
    let bind = config.bind;
    let listener = TcpListener::bind(bind).await?;
    info!(%bind, "frontend listener bound");

    let state = ServerState::new(config)?;
    start_control(&state)?;

    serve(listener, state).await
}

fn start_control(state: &ServerState) -> anyhow::Result<()> {
    let config = Arc::clone(&state.config);
    if !config.control.enabled {
        return Ok(());
    }

    let addr = config.control_addr()?;
    let token = std::env::var(&config.control.token_env)
        .ok()
        .filter(|value| !value.is_empty());

    if !addr.ip().is_loopback() && token.is_none() {
        anyhow::bail!(
            "control.bind is not loopback and {} is not set",
            config.control.token_env
        );
    }
    if token.is_none() {
        warn!(
            env = %config.control.token_env,
            "control plane has no token; mutating endpoints will return 401"
        );
    }

    let control_state = ControlState::new(
        Arc::clone(&state.engine),
        Arc::clone(&state.sessions),
        Arc::clone(&config),
        Arc::clone(&state.credentials),
        token,
    );

    tokio::spawn(async move {
        if let Err(error) = control::serve(addr, control_state).await {
            warn!(%error, "control plane listener stopped");
        }
    });

    Ok(())
}

pub async fn serve(listener: TcpListener, state: ServerState) -> anyhow::Result<()> {
    loop {
        let (socket, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(error) => {
                // A transient error (EMFILE, ECONNABORTED) must not kill the
                // listener: log it and keep serving.
                warn!(%error, "accept failed");
                continue;
            }
        };

        if let Err(error) = configure_stream(&socket) {
            warn!(%peer, %error, "failed to set TCP_NODELAY");
        }

        let conn_id = state.next_id.fetch_add(1, Ordering::Relaxed);
        let pool = Arc::clone(&state.pool);
        let backends = state.backends.clone();
        let connections = state.connections.clone();
        let credentials = Arc::clone(&state.credentials);
        let frontend_tls = state.frontend_tls.clone();
        let config = Arc::clone(&state.config);
        let relay_config = Arc::clone(&state.relay_config);
        let engine = Arc::clone(&state.engine);
        let sessions = Arc::clone(&state.sessions);

        tokio::spawn(async move {
            let mut conn = Conn::new(
                conn_id,
                socket,
                pool,
                frontend_tls,
                (*credentials).clone(),
                backends,
                connections,
                config,
            );
            conn.set_relay_config(relay_config);
            conn.set_chaos(engine, sessions);
            conn.set_peer(peer.to_string());

            if let Err(error) = conn.handle().await {
                // A server-side fault: one session fails, the listener lives on.
                warn!(conn_id, %peer, "session ended with a fault: {error}");
            }
        });
    }
}

/// Small protocol messages dominate PostgreSQL traffic, so Nagle's algorithm
/// must stay off. Kept as a named function so a test can prove it is applied.
fn configure_stream(socket: &tokio::net::TcpStream) -> std::io::Result<()> {
    socket.set_nodelay(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpStream;

    #[tokio::test]
    async fn accepted_sockets_enable_tcp_nodelay() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let addr = listener.local_addr().expect("addr");
        let accept = tokio::spawn(async move { listener.accept().await.expect("accept").0 });
        let _client = TcpStream::connect(addr).await.expect("client");
        let server = accept.await.expect("task");

        configure_stream(&server).expect("configure");
        assert!(server.nodelay().expect("read option"));
    }
}
