//! Who may call the server. The threat is not the household: it is a web page open in someone's
//! browser reaching into the local network, and whoever can reach the port from outside.

use crate::app::App;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use std::net::IpAddr;
use std::sync::Arc;
use zlyva_engine::{guard, InfoHash};

#[derive(Debug, Clone, Default)]
pub struct Rules {
    pub accounts: Vec<(String, String)>,
    pub allow_hosts: Vec<String>,
    pub allow_origins: Vec<String>,
}

fn private_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_unspecified()
                // Carrier-grade NAT range, used by overlay VPNs such as Tailscale.
                || (v4.octets()[0] == 100 && (64..128).contains(&v4.octets()[1]))
        }
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_unique_local()
                || v6.is_unicast_link_local()
                || v6.to_ipv4_mapped().is_some_and(|v4| private_ip(v4.into()))
        }
    }
}

/// Whether a host name can only mean a machine on the local network. A public domain cannot be
/// trusted even when it resolves here: that is exactly what DNS rebinding does.
fn local_name(host: &str, extra: &[String]) -> bool {
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    if let Ok(ip) = host.trim_start_matches('[').trim_end_matches(']').parse::<IpAddr>() {
        return private_ip(ip);
    }
    !host.contains('.')
        || [".localhost", ".local", ".lan", ".home", ".home.arpa", ".internal"]
            .iter()
            .any(|s| host.ends_with(s))
        || extra.iter().any(|h| h.eq_ignore_ascii_case(&host))
}

/// `host[:port]` without the port.
fn host_part(authority: &str) -> &str {
    if let Some(end) = authority.find(']') {
        return &authority[..=end];
    }
    authority.rsplit_once(':').map_or(authority, |(h, port)| {
        if h.contains(':') || !port.bytes().all(|b| b.is_ascii_digit()) {
            authority
        } else {
            h
        }
    })
}

fn host_allowed(headers: &HeaderMap, rules: &Rules) -> bool {
    match headers.get(header::HOST).map(|h| h.to_str()) {
        // A literal address cannot be rebound, public ones included.
        Some(Ok(host)) => {
            let host = host_part(host);
            host.trim_start_matches('[').trim_end_matches(']').parse::<IpAddr>().is_ok()
                // Only Tailscale can point these names anywhere, so they cannot be rebound.
                || host.trim_end_matches('.').to_ascii_lowercase().ends_with(".ts.net")
                || local_name(host, &rules.allow_hosts)
        }
        Some(Err(_)) => false,
        // HTTP/1.0 tools send none; browsers always do.
        None => true,
    }
}

fn origin_allowed(origin: &str, rules: &Rules) -> bool {
    if rules.allow_origins.iter().any(|o| o.eq_ignore_ascii_case(origin)) {
        return true;
    }
    // Sandboxed documents and packaged apps.
    if origin == "null" {
        return false;
    }
    match url::Url::parse(origin) {
        Ok(u) => match u.host_str() {
            Some(host) => matches!(u.scheme(), "file" | "app") || local_name(host, &rules.allow_hosts),
            None => true,
        },
        Err(_) => false,
    }
}

/// The page the server itself sent: its origin is the address it was reached at.
fn same_origin(origin: &str, headers: &HeaderMap) -> bool {
    let host = headers.get(header::HOST).and_then(|h| h.to_str().ok());
    let authority = origin.strip_prefix("http://").or_else(|| origin.strip_prefix("https://"));
    matches!((host, authority), (Some(h), Some(a)) if h.eq_ignore_ascii_case(a))
}

/// Browsers send no `Origin` with images, videos and links, and over plain HTTP no
/// `Sec-Fetch-Site` either. A browser request must show where it came from before a `GET` may
/// change anything; players and scripts are not browsers.
fn may_change_by_get(headers: &HeaderMap, rules: &Rules) -> bool {
    let text = |name: header::HeaderName| headers.get(name).and_then(|v| v.to_str().ok());
    let local_referer = text(header::REFERER).map(|r| {
        url::Url::parse(r).ok().and_then(|u| u.host_str().map(|h| local_name(h, &rules.allow_hosts))) == Some(true)
    });
    // Sent from a public page, whatever claims to be sending it.
    if local_referer == Some(false) && !headers.contains_key(header::ORIGIN) {
        return false;
    }
    if !text(header::USER_AGENT).is_some_and(|a| a.starts_with("Mozilla/")) {
        return true;
    }
    // An `Origin` header has been checked already.
    if headers.contains_key(header::ORIGIN) {
        return true;
    }
    if let Some(site) = headers.get("sec-fetch-site") {
        return matches!(site.as_bytes(), b"same-origin" | b"none");
    }
    local_referer == Some(true)
}

/// A torrent can name this server as its tracker to make it, or another on the same network,
/// do something. No request of ours looks like an announce; ours that are say so.
fn is_announce(headers: &HeaderMap, query: Option<&str>) -> bool {
    headers.contains_key(guard::ANNOUNCE_HEADER) || query.is_some_and(guard::announce_shaped)
}

/// Whether a `GET /stream` would add or save a torrent, or fetch a URL.
fn stream_changes_the_list(app: &App, request: &Request) -> bool {
    let path = request.uri().path();
    if path != "/stream" && !path.starts_with("/stream/") {
        return false;
    }
    url::form_urlencoded::parse(request.uri().query().unwrap_or("").as_bytes()).any(|(key, value)| match &*key {
        "save" | "title" | "poster" | "category" => true,
        "link" => !zlyva_engine::metainfo::parse_magnet(&value).is_ok_and(|m| app.known(m.info_hash)),
        _ => false,
    })
}

fn equal(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |d, (x, y)| d | (x ^ y)) == 0
}

fn authorised(headers: &HeaderMap, rules: &Rules) -> bool {
    let Some(value) = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let Some(encoded) = value.strip_prefix("Basic ") else {
        return false;
    };
    let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(encoded.trim()) else {
        return false;
    };
    let mut ok = false;
    for (user, password) in &rules.accounts {
        ok |= equal(&decoded, format!("{user}:{password}").as_bytes());
    }
    ok
}

/// Requests a video player can make without credentials: reading a torrent somebody with
/// credentials has already added.
fn open_stream(app: &App, request: &Request) -> bool {
    if !matches!(*request.method(), Method::GET | Method::HEAD) {
        return false;
    }
    let path = request.uri().path();
    if path == "/echo" {
        return true;
    }
    if let Some(rest) = path.strip_prefix("/play/") {
        return rest
            .split('/')
            .next()
            .and_then(InfoHash::parse)
            .is_some_and(|h| app.known(h));
    }
    if path == "/stream" || path.starts_with("/stream/") {
        let mut link = None;
        let mut play = false;
        for (key, value) in url::form_urlencoded::parse(request.uri().query().unwrap_or("").as_bytes()) {
            match &*key {
                "link" => link = InfoHash::parse(&value),
                "play" => play = true,
                // Anything that changes the list needs credentials.
                "save" | "title" | "poster" | "category" => return false,
                _ => {}
            }
        }
        return play && link.is_some_and(|h| app.known(h));
    }
    false
}

pub async fn guard(State(app): State<Arc<App>>, request: Request, next: Next) -> Response {
    let rules = &app.rules;
    let headers = request.headers();
    if !host_allowed(headers, rules) {
        return (
            StatusCode::FORBIDDEN,
            "This host name is not allowed. Start the server with --allow-host <name>.\n",
        )
            .into_response();
    }
    if is_announce(headers, request.uri().query()) {
        return (StatusCode::FORBIDDEN, "This is not a tracker.\n").into_response();
    }
    let origin = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()).map(str::to_string);
    if origin.as_deref().is_some_and(|o| !origin_allowed(o, rules) && !same_origin(o, headers)) {
        return (StatusCode::FORBIDDEN, "Requests from this web page are not allowed.\n").into_response();
    }
    // Images, links and forms on other sites send no Origin, but browsers label them.
    let cross_site = headers
        .get("sec-fetch-site")
        .is_some_and(|v| v.as_bytes() == b"cross-site");
    let page = matches!(request.uri().path(), "/" | "/favicon.svg") && request.method() == Method::GET;
    if cross_site && origin.is_none() && !page {
        return (StatusCode::FORBIDDEN, "Cross-site requests are not allowed.\n").into_response();
    }

    if matches!(*request.method(), Method::GET | Method::HEAD)
        && !may_change_by_get(headers, rules)
        && stream_changes_the_list(&app, &request)
    {
        return (StatusCode::FORBIDDEN, "Add this torrent in the web page first.\n").into_response();
    }

    let preflight = request.method() == Method::OPTIONS && origin.is_some();
    if !preflight && !rules.accounts.is_empty() && !open_stream(&app, &request) && !authorised(headers, rules) {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Basic realm=\"zlyva\", charset=\"UTF-8\"")],
            "Authentication required.\n",
        )
            .into_response();
    }

    let mut response = if preflight {
        let mut r = Response::new(Body::empty());
        *r.status_mut() = StatusCode::NO_CONTENT;
        let h = r.headers_mut();
        h.insert("access-control-allow-methods", HeaderValue::from_static("GET, HEAD, POST, OPTIONS"));
        h.insert(
            "access-control-allow-headers",
            HeaderValue::from_static("authorization, content-type, range"),
        );
        h.insert("access-control-allow-private-network", HeaderValue::from_static("true"));
        h.insert("access-control-max-age", HeaderValue::from_static("600"));
        r
    } else {
        next.run(request).await
    };
    let headers = response.headers_mut();
    headers.insert("x-content-type-options", HeaderValue::from_static("nosniff"));
    if let Some(origin) = origin.and_then(|o| HeaderValue::from_str(&o).ok()) {
        headers.insert("access-control-allow-origin", origin);
        headers.insert("access-control-allow-credentials", HeaderValue::from_static("true"));
        headers.insert(
            "access-control-expose-headers",
            HeaderValue::from_static("content-range, content-length, accept-ranges"),
        );
        headers.append(header::VARY, HeaderValue::from_static("origin"));
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_of_a_tracker_client_is_known_whatever_it_asks() {
        let mut ours = HeaderMap::new();
        ours.insert(guard::ANNOUNCE_HEADER, "1".parse().unwrap());
        assert!(is_announce(&ours, Some("link=x&save")));
        assert!(is_announce(&HeaderMap::new(), Some("info_hash=a&peer_id=b")));
        assert!(!is_announce(&HeaderMap::new(), Some("link=x&x=info_hash=")));
    }

    #[test]
    fn public_names_and_pages_are_refused_local_ones_served() {
        let rules = Rules {
            allow_hosts: vec!["films.example.com".into()],
            ..Rules::default()
        };
        let host = |h: &str| {
            let mut m = HeaderMap::new();
            m.insert(header::HOST, h.parse().unwrap());
            host_allowed(&m, &rules)
        };
        for ok in ["192.168.1.20:8090", "localhost:8090", "[::1]:8090", "nas:8090", "media.local", "films.example.com", "203.0.113.5:8090"] {
            assert!(host(ok), "{ok}");
        }
        assert!(!host("attacker.example.com:8090"));
        for ok in ["http://192.168.1.10", "http://localhost:4200", "http://nas", "file://"] {
            assert!(origin_allowed(ok, &rules), "{ok}");
        }
        for bad in ["https://example.com", "null", "http://8.8.8.8", "http://192.168.1.1.nip.io"] {
            assert!(!origin_allowed(bad, &rules), "{bad}");
        }
    }

    #[test]
    fn a_browser_must_show_where_it_is_from_before_a_get_changes_anything() {
        let rules = Rules::default();
        let with = |pairs: &[(&'static str, &str)]| {
            let mut m = HeaderMap::new();
            for (name, value) in pairs {
                m.insert(*name, value.parse().unwrap());
            }
            may_change_by_get(&m, &rules)
        };
        let browser = ("user-agent", "Mozilla/5.0 (SMART-TV)");
        assert!(with(&[("user-agent", "VLC/3.0")]));
        assert!(with(&[]));
        assert!(!with(&[browser]));
        assert!(!with(&[browser, ("referer", "https://example.com/page")]));
        assert!(!with(&[("referer", "https://example.com/page")]));
        assert!(!with(&[browser, ("sec-fetch-site", "cross-site"), ("referer", "http://192.168.1.2/")]));
        assert!(with(&[browser, ("referer", "http://192.168.1.2:8090/")]));
        assert!(with(&[browser, ("sec-fetch-site", "none")]));
    }

    #[test]
    fn the_servers_own_page_is_allowed_under_any_name_it_answers_to() {
        let mut m = HeaderMap::new();
        m.insert(header::HOST, "box.tail1234.ts.net:8090".parse().unwrap());
        assert!(host_allowed(&m, &Rules::default()));
        assert!(same_origin("http://box.tail1234.ts.net:8090", &m));
        assert!(!origin_allowed("https://other.tail9999.ts.net", &Rules::default()));
        assert!(!same_origin("https://other.tail9999.ts.net", &m));
    }

    #[test]
    fn credentials_must_match_exactly() {
        let rules = Rules { accounts: vec![("a".into(), "secret".into())], ..Rules::default() };
        let with = |v: &str| {
            let mut m = HeaderMap::new();
            m.insert(header::AUTHORIZATION, v.parse().unwrap());
            authorised(&m, &rules)
        };
        assert!(with("Basic YTpzZWNyZXQ="));
        assert!(!with("Basic YTpzZWNyZXQx"));
        assert!(!with("Bearer YTpzZWNyZXQ="));
    }
}
