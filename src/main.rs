use std::future::{Future, IntoFuture};
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use axum::Router;
use qoro::{Config, RequestStats, app_with_stats};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::{Instant, MissedTickBehavior, interval_at};
use tracing_subscriber::EnvFilter;

const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);
const SUMMARY_INTERVAL: Duration = Duration::from_secs(60);

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    init_tracing();
    let config = Config::from_env()?;
    let port = config.port;
    let max_body_bytes = config.max_body_bytes;
    let diagnostics = config.diagnostics;
    let (router, stats) = app_with_stats(config)?;

    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let listener = TcpListener::bind(address).await?;
    tracing::info!(
        address = %address,
        max_body_bytes,
        diagnostics,
        "qoro listening on loopback"
    );

    serve(listener, router, &stats, shutdown_signal(), DRAIN_TIMEOUT).await?;
    stats.log_summary();
    tracing::info!("qoro stopped");
    Ok(())
}

async fn serve(
    listener: TcpListener,
    router: Router,
    stats: &RequestStats,
    shutdown: impl Future<Output = ()>,
    drain_timeout: Duration,
) -> std::io::Result<()> {
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server = axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            let _ = shutdown_rx.await;
        })
        .into_future();
    tokio::pin!(server);
    tokio::pin!(shutdown);

    let mut summaries = interval_at(Instant::now() + SUMMARY_INTERVAL, SUMMARY_INTERVAL);
    summaries.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            result = server.as_mut() => return result,
            _ = shutdown.as_mut() => break,
            _ = summaries.tick() => stats.log_summary(),
        }
    }

    let _ = shutdown_tx.send(());
    match tokio::time::timeout(drain_timeout, server.as_mut()).await {
        Ok(result) => result,
        Err(_) => {
            tracing::warn!(
                drain_timeout_secs = drain_timeout.as_secs(),
                "shutdown drain timeout elapsed"
            );
            Ok(())
        }
    }
}

fn init_tracing() {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn,qoro=info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init();
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::warn!(%error, "failed to listen for Ctrl-C");
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => {
                tracing::warn!(%error, "failed to listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    tracing::debug!("shutdown signal received");
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;

    #[tokio::test]
    async fn server_stays_alive_until_shutdown_signal() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = Router::new().route("/healthz", get(|| async { "ok" }));
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let shutdown = async move {
            let _ = shutdown_rx.await;
        };

        let handle = tokio::spawn(async move {
            serve(
                listener,
                router,
                &RequestStats::default(),
                shutdown,
                Duration::from_millis(50),
            )
            .await
        });

        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !handle.is_finished(),
            "server exited before receiving a shutdown signal"
        );

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let response = client
            .get(format!("http://{address}/healthz"))
            .send()
            .await
            .expect("health request");
        assert_eq!(response.status(), 200);

        let _ = shutdown_tx.send(());
        let result = tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("server did not stop after shutdown")
            .expect("server task panicked");
        assert!(result.is_ok());
    }
}
