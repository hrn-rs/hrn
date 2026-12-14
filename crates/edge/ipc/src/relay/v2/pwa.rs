//! The daemon-uploaded PWA (section 9.2): stored per room, served at `/h/<hid>/`.

use bytes::Bytes;
use http::{HeaderValue, Response, StatusCode, header};
use http_body_util::Full;
use sha2::{Digest, Sha256};

/// Path-relative manifest, so an installed app starts at its own `/h/<hid>/`.
pub(crate) const MANIFEST_JSON: &str = r##"{"id":"./","name":"hrn remote","short_name":"hrn","start_url":"./","scope":"./","display":"standalone","orientation":"portrait","background_color":"#0a0b11","theme_color":"#0a0b11","icons":[{"src":"icons/icon-192.png","sizes":"192x192","type":"image/png","purpose":"any"},{"src":"icons/icon-512.png","sizes":"512x512","type":"image/png","purpose":"any"},{"src":"icons/maskable-512.png","sizes":"512x512","type":"image/png","purpose":"maskable"}]}"##;

/// One uploaded bundle.
#[derive(Debug)]
pub(crate) struct Pwa {
    pub(crate) sha: [u8; 32],
    csp: HeaderValue,
    gzip: Bytes,
}

impl Pwa {
    /// Checks `sha == SHA256(gzip)` and that the CSP is a valid header value.
    pub(crate) fn new(sha: [u8; 32], csp: &str, gzip: Vec<u8>) -> Option<Self> {
        let digest: [u8; 32] = Sha256::digest(&gzip).into();
        if digest != sha {
            return None;
        }
        let csp = HeaderValue::from_str(csp).ok()?;
        Some(Self {
            sha,
            csp,
            gzip: Bytes::from(gzip),
        })
    }

    pub(crate) fn response(&self) -> Response<Full<Bytes>> {
        let mut resp = base(
            StatusCode::OK,
            self.gzip.clone(),
            "text/html; charset=utf-8",
        );
        let h = resp.headers_mut();
        h.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        h.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
        h.insert(header::CONTENT_SECURITY_POLICY, self.csp.clone());
        resp
    }
}

pub(crate) fn manifest_response() -> Response<Full<Bytes>> {
    base(
        StatusCode::OK,
        Bytes::from_static(MANIFEST_JSON.as_bytes()),
        "application/manifest+json",
    )
}

/// A static PWA file (`sw.js`, icons) from this binary. Only the service worker's cache name
/// depends on the build, so a relay older than the daemon still serves a working worker.
pub(crate) fn asset_response(
    content_type: &'static str,
    bytes: &'static [u8],
    cache: &'static str,
) -> Response<Full<Bytes>> {
    let mut resp = base(StatusCode::OK, Bytes::from_static(bytes), content_type);
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
    resp
}

pub(crate) fn text(status: StatusCode, msg: &'static str) -> Response<Full<Bytes>> {
    base(
        status,
        Bytes::from_static(msg.as_bytes()),
        "text/plain; charset=utf-8",
    )
}

fn base(status: StatusCode, body: Bytes, content_type: &'static str) -> Response<Full<Bytes>> {
    let mut resp = Response::new(Full::new(body));
    *resp.status_mut() = status;
    let h = resp.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_and_csp_checked() {
        let gz = vec![0x1f, 0x8b, 1, 2, 3];
        let sha: [u8; 32] = Sha256::digest(&gz).into();
        assert!(Pwa::new([0; 32], "default-src 'none'", gz.clone()).is_none());
        assert!(Pwa::new(sha, "bad\ncsp", gz.clone()).is_none());
        let pwa = Pwa::new(sha, "default-src 'none'", gz).expect("pwa");
        let resp = pwa.response();
        assert_eq!(resp.headers()[header::CONTENT_ENCODING], "gzip");
        assert_eq!(resp.headers()[header::VARY], "Accept-Encoding");
        assert_eq!(
            resp.headers()[header::CONTENT_SECURITY_POLICY],
            "default-src 'none'"
        );
        let m: serde_json::Value = serde_json::from_str(MANIFEST_JSON).expect("json");
        assert_eq!(m["start_url"], "./");
    }
}
