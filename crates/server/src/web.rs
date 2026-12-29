//! The built-in interface, compiled into the binary.

use crate::app::App;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use std::borrow::Cow;
use std::sync::Arc;

const POLICY: &str = "default-src 'self'; img-src * data: blob:; media-src 'self' blob:; \
    style-src 'self' 'unsafe-inline'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'";

fn asset(kind: &'static str, body: Cow<'static, str>) -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, kind),
            (header::CACHE_CONTROL, "no-cache"),
            (header::CONTENT_SECURITY_POLICY, POLICY),
            (header::REFERRER_POLICY, "no-referrer"),
        ],
        body,
    )
}

/// A file of `web/`. A debug build reads it from the source tree, so that a change to the
/// interface shows on reload; a release carries its own copy.
macro_rules! file {
    ($name:literal) => {{
        let built_in = include_str!(concat!("../../../web/", $name));
        if cfg!(debug_assertions) {
            std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../web/", $name))
                .map_or(Cow::Borrowed(built_in), Cow::Owned)
        } else {
            Cow::Borrowed(built_in)
        }
    }};
}

pub fn routes() -> Router<Arc<App>> {
    Router::new()
        .route("/", get(|| async { asset("text/html; charset=utf-8", file!("index.html")) }))
        .route("/app.js", get(|| async { asset("text/javascript; charset=utf-8", file!("app.js")) }))
        .route("/player.js", get(|| async { asset("text/javascript; charset=utf-8", file!("player.js")) }))
        .route("/style.css", get(|| async { asset("text/css; charset=utf-8", file!("style.css")) }))
        .route("/favicon.svg", get(|| async { asset("image/svg+xml", file!("favicon.svg")) }))
}
