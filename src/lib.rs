pub mod config;
pub mod error;
pub mod headers;
pub mod proxy;
pub mod session;

use std::fmt;
use std::sync::Arc;

use axum::Router;

pub use config::Config;
pub use proxy::RequestStats;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuildError {
    message: String,
}

impl fmt::Display for BuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for BuildError {}

pub fn app(config: Config) -> Result<Router, BuildError> {
    app_with_stats(config).map(|(router, _)| router)
}

pub fn app_with_stats(config: Config) -> Result<(Router, Arc<RequestStats>), BuildError> {
    build_app(config, proxy::UPSTREAM_BASE)
}

/// Internal constructor used by integration tests to inject a local mock upstream.
#[doc(hidden)]
pub fn app_with_upstream(config: Config, upstream_base: &str) -> Result<Router, BuildError> {
    build_app(config, upstream_base).map(|(router, _)| router)
}

fn build_app(
    config: Config,
    upstream_base: &str,
) -> Result<(Router, Arc<RequestStats>), BuildError> {
    let state =
        proxy::AppState::new(config, upstream_base).map_err(|message| BuildError { message })?;
    let stats = Arc::clone(&state.stats);
    Ok((proxy::router(state), stats))
}
