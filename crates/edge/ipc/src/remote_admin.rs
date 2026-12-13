//! Daemon-owned phone remote access: the opt-in `[remote]` listener lifecycle, pairing codes
//! rendered as QR matrices, and the loopback `/v1/remote/*` admin routes hrn-desk drives.

use crate::http_util::{HeaderProfile, RespBody, err_to_response, json_error, json_ok, read_json};
use crate::mobile_web::{MobileWebBackend, MobileWebHandle, MobileWebServer};
use crate::mobile_web_auth::{
    DeviceInfo, MobileRole, PairingStore, discover_lan_addrs, is_tailscale_ip,
};
use crate::protocol::OkResponse;
use crate::qr::QrMatrix;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use hrn_kernel::{HrnError, Result};
use http::{Method, Request, Response, StatusCode};
use hyper::body::Incoming;
use serde::{Deserialize, Serialize};
use std::fmt::Write as _;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

const PROFILE: HeaderProfile = HeaderProfile::Loopback;
const MAX_PAIR_TTL_SECS: u64 = 3600;

/// `[remote]` configuration exchanged over `GET /v1/remote` and `PUT /v1/remote/config`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteConfigDto {
    /// Whether the phone listener is bound at all.
    #[serde(default)]
    pub enabled: bool,
    /// `loopback`, `tailscale`, `lan`, `all` (`0.0.0.0`), or a literal IP address.
    #[serde(default = "default_bind")]
    pub bind: String,
    /// Listener port; `0` picks one on first start and it is then kept.
    #[serde(default)]
    pub port: u16,
    /// Optional `https://` base shown in the QR instead of the bound address (tunnel, Funnel).
    #[serde(default)]
    pub public_url: String,
    /// Pairing code lifetime in seconds.
    #[serde(default = "default_pair_ttl_secs")]
    pub pair_ttl_secs: u64,
    /// Role granted to newly paired phones.
    #[serde(default = "default_role")]
    pub default_role: MobileRole,
}

fn default_bind() -> String {
    "tailscale".to_owned()
}

const fn default_pair_ttl_secs() -> u64 {
    300
}

const fn default_role() -> MobileRole {
    MobileRole::Control
}

impl Default for RemoteConfigDto {
    fn default() -> Self {
        Self {
            enabled: false,
            bind: default_bind(),
            port: 0,
            public_url: String::new(),
            pair_ttl_secs: default_pair_ttl_secs(),
            default_role: default_role(),
        }
    }
}

/// One address the listener could bind to.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteCandidate {
    /// `loopback`, `tailscale`, or `lan`.
    pub kind: String,
    /// The address.
    pub ip: String,
}

/// Response of `GET /v1/remote` and `PUT /v1/remote/config`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteStatusDto {
    /// Saved configuration.
    pub config: RemoteConfigDto,
    /// Bound `ip:port` while the listener runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound: Option<String>,
    /// Addresses detected on this machine.
    pub candidates: Vec<RemoteCandidate>,
    /// Paired devices with a live session.
    pub devices_active: usize,
    /// `plain_http_lan` when the bearer would cross a LAN unencrypted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
    /// Why the listener is not running although enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Body of `POST /v1/remote/pairings`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreatePairingRequest {
    /// Role for the phone; defaults to `config.default_role`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<MobileRole>,
    /// Code lifetime; defaults to `config.pair_ttl_secs`, capped at one hour.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_secs: Option<u64>,
}

/// QR module grid, row-major, one bit per module, MSB first, rows not padded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QrDto {
    /// Modules per side (no quiet zone).
    pub size: usize,
    /// Base64 of the packed bits.
    pub modules_b64: String,
}

impl QrDto {
    /// Pack `matrix`.
    pub fn from_matrix(matrix: &QrMatrix) -> Self {
        let size = matrix.size();
        let mut bytes = vec![0u8; (size * size).div_ceil(8)];
        for y in 0..size {
            for x in 0..size {
                if matrix.is_dark(x, y) {
                    let i = y * size + x;
                    if let Some(b) = bytes.get_mut(i / 8) {
                        *b |= 0x80 >> (i % 8);
                    }
                }
            }
        }
        Self {
            size,
            modules_b64: B64.encode(bytes),
        }
    }

    /// Whether module (`x`, `y`) is dark; `false` outside the grid or on bad base64.
    pub fn is_dark(&self, x: usize, y: usize) -> bool {
        if x >= self.size || y >= self.size {
            return false;
        }
        let Ok(bytes) = B64.decode(&self.modules_b64) else {
            return false;
        };
        let i = y * self.size + x;
        bytes.get(i / 8).is_some_and(|b| b & (0x80 >> (i % 8)) != 0)
    }
}

/// Response of `POST /v1/remote/pairings`. Holds a live secret: show it, never log it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairingDto {
    /// `<base>/#pair=<code>`, encoded in `qr`.
    pub url: String,
    /// Same code on other detected addresses.
    pub alt_urls: Vec<String>,
    /// `hrn://pair?u=<base>&c=<code>&fp=<host key>` for the Android app.
    pub deep_link: String,
    /// Unix milliseconds after which the code no longer redeems.
    pub expires_ms: u64,
    /// Role the phone will get.
    pub role: MobileRole,
    /// QR of `url`.
    pub qr: QrDto,
}

/// Response of `POST /v1/remote/devices/revoke-all`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RevokeAllResponse {
    /// Device sessions dropped.
    pub revoked: usize,
}

/// Persists `[remote]` after a successful change.
pub type RemoteConfigSink = Box<dyn Fn(&RemoteConfigDto) -> Result<()> + Send + Sync>;

struct Inner {
    config: RemoteConfigDto,
    handle: Option<MobileWebHandle>,
    error: Option<String>,
}

/// Owns the phone listener inside the daemon.
pub struct RemoteController {
    backend: Arc<dyn MobileWebBackend>,
    store: Arc<PairingStore>,
    host_key: String,
    save: RemoteConfigSink,
    inner: tokio::sync::Mutex<Inner>,
}

impl RemoteController {
    /// Create a controller; nothing is bound until [`Self::start`].
    pub fn new(
        backend: Arc<dyn MobileWebBackend>,
        store: Arc<PairingStore>,
        host_key: String,
        config: RemoteConfigDto,
        save: RemoteConfigSink,
    ) -> Arc<Self> {
        Arc::new(Self {
            backend,
            store,
            host_key,
            save,
            inner: tokio::sync::Mutex::new(Inner {
                config,
                handle: None,
                error: None,
            }),
        })
    }

    /// Bind the listener when the saved config enables it. A bind failure is reported in the
    /// status, not returned, so a busy port never keeps the daemon from starting.
    pub async fn start(&self) -> RemoteStatusDto {
        let mut inner = self.inner.lock().await;
        let config = inner.config.clone();
        if let Err(err) = self.rebind(&mut inner, &config).await {
            inner.error = Some(err.to_string());
        }
        self.status_of(&inner)
    }

    /// Current state.
    pub async fn status(&self) -> RemoteStatusDto {
        let inner = self.inner.lock().await;
        self.status_of(&inner)
    }

    /// Validate, rebind, then save `config`. On failure the previous listener keeps running.
    pub async fn update(&self, mut config: RemoteConfigDto) -> Result<RemoteStatusDto> {
        validate(&config)?;
        let mut inner = self.inner.lock().await;
        if config.enabled {
            let ip = resolve_bind(&config.bind)?;
            let unchanged = inner.handle.as_ref().is_some_and(|h| {
                h.addr().ip() == ip && (config.port == 0 || config.port == h.addr().port())
            });
            if !unchanged {
                let handle = MobileWebServer::bind_with_store(
                    SocketAddr::new(ip, config.port),
                    Arc::clone(&self.backend),
                    Arc::clone(&self.store),
                )
                .await
                .map_err(|e| {
                    HrnError::Conflict(format!("cannot listen on {ip}:{}: {e}", config.port))
                })?;
                if let Some(old) = inner.handle.replace(handle) {
                    old.shutdown().await;
                }
            }
            if let Some(h) = inner.handle.as_ref() {
                config.port = h.addr().port();
            }
        } else if let Some(old) = inner.handle.take() {
            old.shutdown().await;
        }
        (self.save)(&config)?;
        inner.config = config;
        inner.error = None;
        Ok(self.status_of(&inner))
    }

    /// Mint a pairing code for the running listener.
    pub async fn create_pairing(&self, req: &CreatePairingRequest) -> Result<PairingDto> {
        let inner = self.inner.lock().await;
        let Some(handle) = inner.handle.as_ref() else {
            return Err(HrnError::InvalidState(
                "remote access is off; enable it first".to_owned(),
            ));
        };
        let role = req.role.unwrap_or(inner.config.default_role);
        let ttl_secs = req
            .ttl_secs
            .unwrap_or(inner.config.pair_ttl_secs)
            .clamp(30, MAX_PAIR_TTL_SECS);
        let code = self
            .store
            .create_pairing(role, Duration::from_secs(ttl_secs))?;
        let (base, alts) = display_bases(handle.addr(), &inner.config.public_url);
        let url = format!("{base}/#pair={code}");
        let qr = QrDto::from_matrix(&QrMatrix::encode(&url)?);
        Ok(PairingDto {
            deep_link: format!(
                "hrn://pair?u={}&c={code}&fp={}",
                percent_encode(&base),
                percent_encode(&self.host_key)
            ),
            alt_urls: alts.iter().map(|b| format!("{b}/#pair={code}")).collect(),
            url,
            expires_ms: crate::auth::now_unix_ms().saturating_add(ttl_secs * 1000),
            role,
            qr,
        })
    }

    /// Paired devices, oldest first.
    pub fn devices(&self) -> Vec<DeviceInfo> {
        self.store.list_devices()
    }

    /// Revoke one device; `false` when unknown.
    pub fn revoke(&self, id: &str) -> bool {
        self.store.revoke_device(id)
    }

    /// Revoke every device and outstanding code.
    pub fn revoke_all(&self) -> usize {
        self.store.revoke_all()
    }

    /// Stop the listener (daemon shutdown).
    pub async fn shutdown(&self) {
        if let Some(h) = self.inner.lock().await.handle.take() {
            h.shutdown().await;
        }
    }

    async fn rebind(&self, inner: &mut Inner, config: &RemoteConfigDto) -> Result<()> {
        if let Some(old) = inner.handle.take() {
            old.shutdown().await;
        }
        if !config.enabled {
            return Ok(());
        }
        let ip = resolve_bind(&config.bind)?;
        let handle = MobileWebServer::bind_with_store(
            SocketAddr::new(ip, config.port),
            Arc::clone(&self.backend),
            Arc::clone(&self.store),
        )
        .await?;
        if config.port == 0 {
            let mut saved = config.clone();
            saved.port = handle.addr().port();
            (self.save)(&saved)?;
            inner.config = saved;
        }
        inner.handle = Some(handle);
        inner.error = None;
        Ok(())
    }

    fn status_of(&self, inner: &Inner) -> RemoteStatusDto {
        let bound = inner.handle.as_ref().map(MobileWebHandle::addr);
        RemoteStatusDto {
            config: inner.config.clone(),
            bound: bound.map(|a| a.to_string()),
            candidates: candidates(),
            devices_active: self.store.connected_count(),
            warning: bound.and_then(|a| transport_warning(a.ip(), &inner.config.public_url)),
            error: inner.error.clone(),
        }
    }
}

fn validate(config: &RemoteConfigDto) -> Result<()> {
    let url = config.public_url.trim();
    if !url.is_empty() && !url.starts_with("https://") && !url.starts_with("http://") {
        return Err(HrnError::Config(
            "public_url must start with https:// or http://".to_owned(),
        ));
    }
    if url.contains('#') || url.contains('?') {
        return Err(HrnError::Config(
            "public_url must not carry a query or fragment".to_owned(),
        ));
    }
    if config.enabled {
        resolve_bind(&config.bind)?;
    }
    Ok(())
}

/// Resolve a `bind` setting to an address.
pub fn resolve_bind(bind: &str) -> Result<IpAddr> {
    let bind = bind.trim();
    match bind {
        "loopback" | "" => Ok(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        "all" => Ok(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
        "tailscale" => discover_lan_addrs()
            .into_iter()
            .find(|ip| is_tailscale_ip(*ip))
            .ok_or_else(|| HrnError::Config("no Tailscale address on this machine".to_owned())),
        "lan" => discover_lan_addrs()
            .into_iter()
            .find(|ip| !is_tailscale_ip(*ip))
            .ok_or_else(|| HrnError::Config("no LAN address on this machine".to_owned())),
        literal => literal
            .parse()
            .map_err(|_| HrnError::Config(format!("invalid remote bind `{literal}`"))),
    }
}

/// Addresses worth offering in a picker.
pub fn candidates() -> Vec<RemoteCandidate> {
    let mut out = vec![RemoteCandidate {
        kind: "loopback".to_owned(),
        ip: Ipv4Addr::LOCALHOST.to_string(),
    }];
    out.extend(discover_lan_addrs().into_iter().map(|ip| {
        RemoteCandidate {
            kind: if is_tailscale_ip(ip) {
                "tailscale"
            } else {
                "lan"
            }
            .to_owned(),
            ip: ip.to_string(),
        }
    }));
    out
}

/// `plain_http_lan` when phones would send the bearer over an unencrypted LAN hop.
pub fn transport_warning(bound: IpAddr, public_url: &str) -> Option<String> {
    let public = public_url.trim();
    if !public.is_empty() {
        return (!public.starts_with("https://")).then(|| "plain_http_public_url".to_owned());
    }
    if bound.is_loopback() || is_tailscale_ip(bound) {
        return None;
    }
    Some("plain_http_lan".to_owned())
}

fn display_bases(bound: SocketAddr, public_url: &str) -> (String, Vec<String>) {
    let public = public_url.trim().trim_end_matches('/');
    let port = bound.port();
    let lan: Vec<String> = if bound.ip().is_unspecified() {
        discover_lan_addrs()
            .into_iter()
            .map(|ip| format!("http://{}", SocketAddr::new(ip, port)))
            .collect()
    } else {
        Vec::new()
    };
    if !public.is_empty() {
        return (public.to_owned(), lan.into_iter().take(3).collect());
    }
    if bound.ip().is_unspecified() {
        let mut it = lan.into_iter();
        let primary = it
            .next()
            .unwrap_or_else(|| format!("http://127.0.0.1:{port}"));
        return (primary, it.take(3).collect());
    }
    (format!("http://{bound}"), Vec::new())
}

fn percent_encode(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

/// Route an authenticated loopback `/v1/remote/*` request.
pub(crate) async fn handle_remote_admin_request(
    ctrl: &RemoteController,
    method: &Method,
    segs: &[&str],
    req: Request<Incoming>,
) -> Response<RespBody> {
    match (method, segs) {
        (&Method::GET, ["v1", "remote"]) => json_ok(PROFILE, StatusCode::OK, &ctrl.status().await),
        (&Method::PUT, ["v1", "remote", "config"]) => {
            match read_json::<RemoteConfigDto>(req, PROFILE).await {
                Ok(cfg) => match ctrl.update(cfg).await {
                    Ok(status) => json_ok(PROFILE, StatusCode::OK, &status),
                    Err(err) => err_to_response(PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::POST, ["v1", "remote", "pairings"]) => {
            match read_json::<CreatePairingRequest>(req, PROFILE).await {
                Ok(body) => match ctrl.create_pairing(&body).await {
                    Ok(p) => json_ok(PROFILE, StatusCode::CREATED, &p),
                    Err(err) => err_to_response(PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::GET, ["v1", "remote", "devices"]) => {
            json_ok(PROFILE, StatusCode::OK, &ctrl.devices())
        }
        (&Method::POST, ["v1", "remote", "devices", "revoke-all"]) => json_ok(
            PROFILE,
            StatusCode::OK,
            &RevokeAllResponse {
                revoked: ctrl.revoke_all(),
            },
        ),
        (&Method::POST, ["v1", "remote", "devices", id, "revoke"]) => {
            if ctrl.revoke(id) {
                json_ok(PROFILE, StatusCode::OK, &OkResponse { ok: true })
            } else {
                err_to_response(
                    PROFILE,
                    &HrnError::NotFound(format!("device `{id}` is not paired")),
                )
            }
        }
        _ => json_error(PROFILE, StatusCode::NOT_FOUND, "unknown remote route"),
    }
}

#[cfg(test)]
#[path = "remote_admin_tests.rs"]
mod tests;
