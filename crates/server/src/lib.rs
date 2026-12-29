//! The streaming server, as a library so the TV app can run it inside its own process.
#![forbid(unsafe_code)]

mod api;
mod app;
mod db;
mod security;
mod remux;
mod settings;
mod stream;
mod web;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use zlyva_engine::session::{Config, Session};

pub use security::Rules;

#[derive(Debug, Clone)]
pub struct Options {
    pub listen: SocketAddr,
    pub data_dir: PathBuf,
    /// Upper bound for the memory cache whatever the settings ask for.
    pub memory_limit: Option<u64>,
    /// Cache size used until settings are saved.
    pub cache_size: Option<u64>,
    pub rules: Rules,
    pub ffmpeg: Option<PathBuf>,
    pub peer_port: Option<u16>,
    pub dht: bool,
    pub default_trackers: bool,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            listen: SocketAddr::from(([0, 0, 0, 0], 8090)),
            data_dir: PathBuf::from("zlyva-data"),
            memory_limit: None,
            cache_size: None,
            rules: Rules::default(),
            ffmpeg: None,
            peer_port: None,
            dht: true,
            default_trackers: true,
        }
    }
}

/// A server that is running.
pub struct Server {
    app: Arc<app::App>,
    address: SocketAddr,
    stop: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

impl Server {
    pub async fn start(options: Options) -> std::io::Result<Server> {
        std::fs::create_dir_all(&options.data_dir)?;
        let db = db::Db::open(&options.data_dir)?;
        let settings = match db.load_settings()? {
            Some(s) => s,
            None => {
                let mut s = settings::Settings::default();
                if let Some(size) = options.cache_size {
                    s.cache_size = size.max(32 << 20);
                }
                s
            }
        };
        // Bind first: a taken port should fail before torrents start.
        let listener = tokio::net::TcpListener::bind(options.listen).await?;
        let address = listener.local_addr()?;

        let mut config = Config {
            listen_port: options.peer_port.unwrap_or(settings.peers_listen_port),
            dht: options.dht && !settings.disable_dht,
            dht_nodes: db.dht_nodes(),
            ..Config::default()
        };
        settings.apply(&mut config, &options.data_dir, options.memory_limit);
        if !options.default_trackers {
            config.default_trackers.clear();
        }
        let session = Session::start(config).await?;
        let client = |builder: reqwest::ClientBuilder| {
            builder
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(30))
                .user_agent(concat!("zlyva/", env!("CARGO_PKG_VERSION")))
                .build()
                .map_err(std::io::Error::other)
        };
        let tls = || zlyva_engine::session::tls_config().map(|c| reqwest::Client::builder().tls_backend_preconfigured(c));
        let downloads = app::Downloads {
            home: client(tls()?.dns_resolver(zlyva_engine::guard::Resolver))?,
            outside: client(tls()?.dns_resolver(zlyva_engine::guard::OutsideResolver))?,
        };
        let app = Arc::new(app::App::new(
            session,
            db,
            settings,
            options.rules,
            options.memory_limit,
            !options.default_trackers,
            options.ffmpeg,
            downloads,
        ));
        let router = api::routes()
            .merge(web::routes())
            .merge(remux::routes())
            .layer(axum::middleware::from_fn_with_state(app.clone(), security::guard))
            .with_state(app.clone());
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let serving = app.clone();
        let task = tokio::spawn(async move {
            let save_nodes = async {
                loop {
                    tokio::time::sleep(Duration::from_secs(600)).await;
                    serving.db.set_dht_nodes(serving.session.dht_nodes());
                }
            };
            tokio::select! {
                result = axum::serve(listener, router) => {
                    if let Err(e) = result {
                        tracing::error!(error = %e, "server stopped");
                    }
                }
                _ = save_nodes => {}
                _ = stopped => {}
            }
        });
        Ok(Server { app, address, stop, task })
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    pub fn peer_port(&self) -> u16 {
        self.app.session.listen_port()
    }

    /// Stops the torrents (telling their trackers) and then the listener.
    pub async fn shutdown(self) {
        self.app.db.set_dht_nodes(self.app.session.dht_nodes());
        self.app.session.shutdown().await;
        // Give trackers a moment to hear that we left, and streams to end.
        tokio::time::sleep(Duration::from_millis(400)).await;
        let _ = self.stop.send(());
        // A paused player keeps its response open for as long as it likes: do not wait for it.
        let _ = tokio::time::timeout(Duration::from_secs(2), self.task).await;
        self.app.db.flush();
    }
}
