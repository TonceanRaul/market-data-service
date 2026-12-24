//! Wires everything together. Used by the server binary and by the integration tests.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use anyhow::{Context, Result};
use engine::{EngineBuilder, EngineConfig, Exchange};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tonic::transport::server::TcpIncoming;
use tracing::{info, warn};

use crate::books;
use crate::config::{Config, WaitStrategy};
use crate::dispatcher::Dispatcher;
use crate::feeds::Feed;
use crate::grpc::MarketDataService;
use crate::http::{self, HttpState};
use crate::hub::Hub;
use crate::instruments::Instruments;
use crate::latest;
use crate::metrics::Metrics;
use crate::proto::market_data_server::MarketDataServer;
use crate::redis_state::RedisState;
use crate::site::{self, Site};

pub struct App {
    /// Actual addresses, useful when the configured port is 0.
    pub grpc_addr: SocketAddr,
    pub http_addr: SocketAddr,
    stop: CancellationToken,
    stop_dispatcher: Arc<AtomicBool>,
    dispatcher: Option<JoinHandle<()>>,
    hub: Arc<Hub>,
    feeds: TaskTracker,
    servers: TaskTracker,
    redis: TaskTracker,
    stop_redis: CancellationToken,
}

impl App {
    pub async fn start(cfg: Config) -> Result<Self> {
        crate::feeds::install_tls();
        let instruments = Arc::new(Instruments::new(&cfg.binance_symbols, &cfg.coinbase_symbols)?);
        // One feed per exchange that has symbols; the index here is the engine's feed index.
        let exchanges: Vec<(Exchange, String)> = [
            (Exchange::Binance, cfg.binance_url.clone()),
            (Exchange::Coinbase, cfg.coinbase_url.clone()),
        ]
        .into_iter()
        .filter(|(e, _)| !instruments.on(*e).is_empty())
        .collect();
        let names: Vec<Exchange> = exchanges.iter().map(|(e, _)| *e).collect();
        let metrics = Arc::new(Metrics::new(&names)?);
        let (mut latest_writer, latest_reader) = latest::new(instruments.len());
        let hub = Hub::new(instruments.len(), cfg.subscriber_queue, cfg.max_subscribers);

        // Bind first: a port conflict should fail before anything else starts.
        let grpc_listener = TcpListener::bind(cfg.grpc_addr).await.context("GRPC_ADDR")?;
        let http_listener = TcpListener::bind(cfg.http_addr).await.context("HTTP_ADDR")?;
        let (grpc_addr, http_addr) = (grpc_listener.local_addr()?, http_listener.local_addr()?);

        let (redis, stop_redis) = (TaskTracker::new(), CancellationToken::new());
        if let Some(url) = cfg.redis_url.as_deref().filter(|u| !u.is_empty()) {
            let mut state = RedisState::new(url, instruments.clone(), metrics.clone())?;
            state.warm_load(&mut latest_writer).await;
            let (every, ttl) = (
                Duration::from_millis(cfg.redis_flush_ms),
                Duration::from_secs(cfg.redis_ttl_secs),
            );
            redis.spawn(state.run(latest_reader.clone(), every, ttl, stop_redis.clone()));
        }

        let idle_sleep_us = match cfg.wait_strategy {
            WaitStrategy::Spin => 0,
            WaitStrategy::Backoff => cfg.idle_sleep_us,
        };
        let mut builder = EngineBuilder::new(EngineConfig {
            idle_sleep_us,
            cpu: cfg.engine_cpu,
            ..Default::default()
        })?;
        for (exchange, _) in &exchanges {
            builder.add_feed(*exchange, &instruments.on(*exchange))?;
        }
        let (producers, ticks, stats) = builder.start()?;

        let stop_dispatcher = Arc::new(AtomicBool::new(false));
        let dispatcher = Dispatcher {
            ticks,
            latest: latest_writer,
            hub: hub.clone(),
            instruments: instruments.clone(),
            metrics: metrics.clone(),
            idle_sleep: Duration::from_micros(idle_sleep_us.into()),
            stop: stop_dispatcher.clone(),
        };
        let dispatcher = std::thread::Builder::new()
            .name("md-dispatcher".into())
            .spawn(move || dispatcher.run())?;

        let stop = CancellationToken::new();
        let feeds = TaskTracker::new();
        let books = books::start(&cfg, &instruments, &metrics, &feeds, &stop);
        for ((exchange, url), producer) in exchanges.into_iter().zip(producers) {
            let feed = Feed {
                exchange,
                url,
                symbols: instruments
                    .on(exchange)
                    .iter()
                    .map(|(native, _)| native.to_string())
                    .collect(),
                idle_timeout: Duration::from_secs(cfg.feed_idle_secs),
                producer,
                metrics: metrics.clone(),
            };
            feeds.spawn(feed.run(stop.clone()));
        }

        let servers = TaskTracker::new();
        let site = Site::new(
            metrics.clone(),
            stats.clone(),
            latest_reader.clone(),
            instruments.clone(),
            names.clone(),
            books.clone(),
        );
        servers.spawn(site.clone().run(stop.clone()));
        let router = http::router(HttpState {
            metrics: metrics.clone(),
            stats,
            latest: latest_reader.clone(),
            instruments: instruments.clone(),
            feeds: names,
        })
        .merge(site::router(site));
        let http_stop = stop.clone();
        servers.spawn(async move {
            let serve =
                axum::serve(http_listener, router).with_graceful_shutdown(http_stop.cancelled_owned());
            if let Err(e) = serve.await {
                warn!(error = %e, "HTTP server failed");
            }
        });

        let (health, health_service) = tonic_health::server::health_reporter();
        let service = MarketDataServer::new(MarketDataService {
            instruments,
            latest: latest_reader,
            hub: hub.clone(),
            metrics: metrics.clone(),
            books,
            book_streams: Arc::new(Semaphore::new(cfg.max_subscribers)),
        });
        health.set_serving::<MarketDataServer<MarketDataService>>().await;
        let reflection = tonic_reflection::server::Builder::configure()
            .register_encoded_file_descriptor_set(crate::proto::DESCRIPTOR)
            .build_v1()?;
        let grpc = tonic::transport::Server::builder()
            .http2_keepalive_interval(Some(Duration::from_secs(20))) // finds clients that vanished
            .add_service(health_service)
            .add_service(reflection)
            .add_service(service);
        let grpc_stop = stop.clone();
        servers.spawn(async move {
            let incoming = TcpIncoming::from(grpc_listener).with_nodelay(Some(true));
            if let Err(e) = grpc
                .serve_with_incoming_shutdown(incoming, grpc_stop.cancelled_owned())
                .await
            {
                warn!(error = %e, "gRPC server failed");
            }
        });

        // Gauge of active subscriptions, off the hot path.
        let (gauge_hub, gauge_stop) = (hub.clone(), stop.clone());
        servers.spawn(async move {
            let mut every = tokio::time::interval(Duration::from_secs(1));
            loop {
                tokio::select! {
                    _ = gauge_stop.cancelled() => return,
                    _ = every.tick() => metrics.subscribers.set(gauge_hub.subscribers() as i64),
                }
            }
        });

        info!(%grpc_addr, %http_addr, "market data service started");
        Ok(Self {
            grpc_addr,
            http_addr,
            stop,
            stop_dispatcher,
            dispatcher: Some(dispatcher),
            hub,
            feeds,
            servers,
            redis,
            stop_redis,
        })
    }

    /// Stops in pipeline order: feeds, dispatcher, client streams, and Redis last (final write).
    pub async fn shutdown(mut self) {
        info!("shutting down");
        self.stop.cancel();
        self.feeds.close();
        self.feeds.wait().await;
        self.stop_dispatcher.store(true, Relaxed);
        if let Some(d) = self.dispatcher.take() {
            // At most one batch plus one short sleep, so blocking here is fine.
            let _ = d.join();
        }
        self.hub.close();
        self.servers.close();
        if tokio::time::timeout(Duration::from_secs(5), self.servers.wait())
            .await
            .is_err()
        {
            warn!("some clients did not disconnect in time");
        }
        self.stop_redis.cancel();
        self.redis.close();
        let _ = tokio::time::timeout(Duration::from_secs(5), self.redis.wait()).await;
    }
}
