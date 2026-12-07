//! The market-data routes, and the hooks the server calls on every response.
//!
//! The server ([`crate::market_data::server`]) owns framing, the connection cap and the method
//! check; everything else is answered here. [`route`] dispatches from [`ROUTES`] alone, so the
//! table is the one list of paths there is. It is empty for now: every path answers `404`.
//!
//! Every response the server writes passes through [`finish`] once, its own `400`, `405`, `408`
//! and `429` included, so headers common to every answer are set in one place.

use crate::market_data::server::{own_error, FtResponse, Request, RequestCtx};

/// A route handler. Pure: reads the request and the loaded snapshot, never an ingest store.
pub type Handler = fn(&Request, &RequestCtx) -> FtResponse;

/// `(method, path, handler)`, matched on the exact path as sent. A `GET` route answers `HEAD`
/// too; the server drops the body.
pub const ROUTES: &[(&str, &str, Handler)] = &[];

/// Links and terms the routes put in their answers, built once at server start so a handler never
/// takes one from the request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RouteConfig {
    pub base_url: String,
    pub docs_url: String,
    pub attribution_url: String,
    pub terms_url: String,
}

const TEXT_PLAIN: &str = "text/plain; charset=utf-8";

/// Answer a `GET` or `HEAD` request from [`ROUTES`]; anything else is `404`.
pub fn route(req: &Request, ctx: &RequestCtx) -> FtResponse {
    let method = if req.method == "HEAD" {
        "GET"
    } else {
        req.method.as_str()
    };
    ROUTES
        .iter()
        .find(|(m, p, _)| *m == method && *p == req.path)
        .map(|(_, _, handler)| handler(req, ctx))
        .unwrap_or_else(|| own_error(404))
}

/// Set what every response carries. Called once per response, after the route or the server
/// built it. A header value holding CR, LF or NUL is refused after this runs: the response is
/// replaced by `server_problem(500)`, which is passed through here in turn. Leaves a `Cache-Control` the server set alone. For a head the server refused or timed
/// out on, `req` is `Request::default()`: there is no request to read.
pub fn finish(resp: &mut FtResponse, req: &Request, cfg: &RouteConfig) {
    let _ = (req, cfg);
    // Lets the server's tests count the calls per response.
    #[cfg(test)]
    resp.headers.push(("X-Test-Finished", "1".to_string()));
    #[cfg(not(test))]
    let _ = resp;
}

/// The answer to a connection over the cap. The server adds `Connection: close` and closes.
pub fn shed_response() -> FtResponse {
    FtResponse {
        status: 429,
        content_type: TEXT_PLAIN,
        headers: vec![("Retry-After", "1".to_string())],
        body: b"too many connections\n".to_vec(),
    }
}

/// The body of an error the server raises itself: `400` (framing), `404` (no route), `405`, `408`
/// and `500` (a header value that cannot go on the wire). The server adds `Cache-Control: no-store`.
pub fn server_problem(status: u16) -> FtResponse {
    let body: &[u8] = match status {
        400 => b"bad request\n",
        404 => b"not found\n",
        405 => b"method not allowed\n",
        408 => b"request timeout\n",
        500 => b"internal server error\n",
        _ => b"error\n",
    };
    FtResponse {
        status,
        content_type: TEXT_PLAIN,
        headers: Vec::new(),
        body: body.to_vec(),
    }
}
