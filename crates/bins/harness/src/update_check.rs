//! Release checks for the daemon and `hrn update --check`: install-method detection, the
//! `update-check.json` cache, `ETag` lookups with a `releases/latest` HEAD fallback on rate
//! limits, and staging a verified `<exe>.new` beside the running binary.

use super::{
    MAX_ASSET_BYTES, MAX_META_BYTES, ReleaseInfo, UpdateChannel, current_target_triple_hints,
    http_fetch, http_get_verified, is_newer_version, parse_release_response,
    parse_sha256_for_asset, release_version, select_release_assets, upstream_error,
    validate_hop_url, validate_repo_slug, validate_update_url, verify_sha256,
};
use crate::update_archive::{ExtractedBinaries, extract_release_binaries, hrn_ast_exe_name};
use hrn_edge_http::HttpClient;
use hrn_edge_ipc::{StagedUpdateDto, UpdateStatusDto};
use hrn_kernel::{HrnError, Result};
use serde::{Deserialize, Serialize};
use std::fs::{self, OpenOptions};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Set to anything but `0`/`false`/empty to turn background checks off.
pub(crate) const NO_UPDATE_CHECK_ENV: &str = "HRN_NO_UPDATE_CHECK";
/// Cache file name inside the per-user data directory.
pub(crate) const CACHE_FILE: &str = "update-check.json";
const MAX_CACHE_BYTES: u64 = 64 * 1024;

static WRITE_SEQ: AtomicU64 = AtomicU64::new(1);

/// How this `hrn` binary was installed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InstallMethod {
    Standalone,
    Scoop,
    Homebrew,
    Winget,
    Cargo,
    Unknown,
}

impl InstallMethod {
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Standalone => "standalone",
            Self::Scoop => "scoop",
            Self::Homebrew => "homebrew",
            Self::Winget => "winget",
            Self::Cargo => "cargo",
            Self::Unknown => "unknown",
        }
    }

    /// The package-manager command for installs `hrn` must not replace itself.
    pub(crate) const fn managed_command(self) -> Option<&'static str> {
        match self {
            Self::Scoop => Some("scoop update hrn"),
            Self::Homebrew => Some("brew upgrade hrn-rs/tap/hrn"),
            Self::Winget => Some("winget upgrade hrn-rs.hrn"),
            Self::Standalone | Self::Cargo | Self::Unknown => None,
        }
    }

    /// Classify `exe` by its path, then by its resolved path (Homebrew links into the Cellar).
    pub(crate) fn detect(exe: Option<&Path>) -> Self {
        let Some(exe) = exe else {
            return Self::Unknown;
        };
        if let Some(found) = classify_path(&exe.to_string_lossy()) {
            return found;
        }
        fs::canonicalize(exe)
            .ok()
            .and_then(|real| classify_path(&real.to_string_lossy()))
            .unwrap_or(Self::Standalone)
    }
}

fn classify_path(raw: &str) -> Option<InstallMethod> {
    let p = raw.replace('\\', "/").to_ascii_lowercase();
    if p.contains("/scoop/apps/") {
        Some(InstallMethod::Scoop)
    } else if p.contains("/winget/packages/") || p.contains("/microsoft/winget/links/") {
        Some(InstallMethod::Winget)
    } else if ["/opt/homebrew/", "/usr/local/cellar/", "/home/linuxbrew/"]
        .iter()
        .any(|root| p.starts_with(root))
    {
        Some(InstallMethod::Homebrew)
    } else if p.contains("/.cargo/bin/") {
        Some(InstallMethod::Cargo)
    } else {
        None
    }
}

/// `HRN_NO_UPDATE_CHECK` value that disables background checks.
pub(crate) fn env_opts_out(value: Option<&str>) -> bool {
    value.is_some_and(|v| {
        let v = v.trim();
        !v.is_empty() && v != "0" && !v.eq_ignore_ascii_case("false")
    })
}

/// On-disk `update-check.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct UpdateCache {
    #[serde(default)]
    pub(crate) checked_at: Option<i64>,
    #[serde(default)]
    pub(crate) etag: Option<String>,
    #[serde(default)]
    pub(crate) latest_version: Option<String>,
    #[serde(default)]
    pub(crate) release_url: Option<String>,
    #[serde(default)]
    pub(crate) dismissed_version: Option<String>,
    #[serde(default)]
    pub(crate) staged_version: Option<String>,
    /// `owner/repo@channel` the cached answer belongs to.
    #[serde(default)]
    pub(crate) source: Option<String>,
}

impl UpdateCache {
    /// Read the cache; a missing, oversized or corrupt file reads as empty, and fields that
    /// fail validation read as unset.
    pub(crate) fn load(path: &Path) -> Self {
        let Ok(meta) = fs::symlink_metadata(path) else {
            return Self::default();
        };
        if !meta.is_file() || meta.len() > MAX_CACHE_BYTES {
            return Self::default();
        }
        fs::read(path)
            .ok()
            .and_then(|raw| serde_json::from_slice::<Self>(&raw).ok())
            .map(Self::sanitized)
            .unwrap_or_default()
    }

    fn sanitized(mut self) -> Self {
        let plain = |v: &Option<String>| v.as_deref().is_some_and(is_plain_version);
        if !plain(&self.latest_version) {
            self.latest_version = None;
            self.etag = None;
        }
        if !plain(&self.dismissed_version) {
            self.dismissed_version = None;
        }
        if !plain(&self.staged_version) {
            self.staged_version = None;
        }
        if self.etag.as_deref().is_some_and(|t| !is_header_safe(t)) {
            self.etag = None;
        }
        let repo = self
            .source
            .as_deref()
            .and_then(|s| s.split_once('@'))
            .map(|(repo, _)| repo)
            .filter(|repo| validate_repo_slug(repo).is_ok());
        let url_ok = match (&self.release_url, repo, &self.latest_version) {
            (Some(url), Some(repo), Some(latest)) => is_release_page_url(url, repo, latest),
            _ => false,
        };
        if !url_ok {
            self.release_url = None;
        }
        self
    }

    pub(crate) fn save(&self, path: &Path) -> Result {
        let raw = serde_json::to_vec_pretty(self)
            .map_err(|e| HrnError::Internal(format!("encode update cache: {e}")))?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        write_file_replacing(path, &raw, false)
    }

    fn reset_if_source_changed(&mut self, source: &str) {
        if self.source.as_deref() != Some(source) {
            *self = Self {
                dismissed_version: self.dismissed_version.take(),
                staged_version: self.staged_version.take(),
                source: Some(source.to_owned()),
                ..Self::default()
            };
        }
    }
}

/// Where release metadata and the web fallback live. Tests point these at a loopback server.
#[derive(Clone, Debug)]
pub(crate) struct Endpoints {
    pub(crate) api: String,
    pub(crate) web: String,
    pub(crate) loopback_prefix: Option<String>,
}

impl Endpoints {
    pub(crate) fn github() -> Self {
        Self {
            api: "https://api.github.com".to_owned(),
            web: "https://github.com".to_owned(),
            loopback_prefix: None,
        }
    }

    fn prefix(&self) -> Option<&str> {
        self.loopback_prefix.as_deref()
    }

    fn release_url(&self, repo: &str, channel: UpdateChannel) -> String {
        match channel {
            UpdateChannel::Stable => format!("{}/repos/{repo}/releases/latest", self.api),
            UpdateChannel::Canary => format!("{}/repos/{repo}/releases?per_page=10", self.api),
        }
    }
}

/// Answer to one latest-release lookup.
#[derive(Debug)]
pub(crate) enum Lookup {
    Fresh {
        release: Box<ReleaseInfo>,
        etag: Option<String>,
    },
    NotModified,
    /// Tag read from the `releases/latest` redirect after the API rate-limited us.
    Redirected {
        tag: String,
        url: String,
    },
}

fn user_agent() -> (String, String) {
    (
        "User-Agent".to_owned(),
        format!("hrn-update/{}", env!("CARGO_PKG_VERSION")),
    )
}

pub(crate) async fn lookup_latest(
    client: &HttpClient,
    ep: &Endpoints,
    repo: &str,
    channel: UpdateChannel,
    etag: Option<&str>,
) -> Result<Lookup> {
    let url = ep.release_url(repo, channel);
    let mut headers = Vec::new();
    if let Some(tag) = etag.filter(|t| is_header_safe(t)) {
        headers.push(("If-None-Match".to_owned(), tag.to_owned()));
    }
    let resp = http_fetch(client, &url, &headers, MAX_META_BYTES, ep.prefix()).await?;
    match resp.status.as_u16() {
        304 if etag.is_some() => Ok(Lookup::NotModified),
        403 | 429 if channel == UpdateChannel::Stable => head_fallback(client, ep, repo).await,
        code if (200..300).contains(&code) => {
            if resp.truncated {
                return Err(HrnError::Tool(
                    "release metadata exceeded maximum size".to_owned(),
                ));
            }
            let release = parse_release_response(&String::from_utf8_lossy(&resp.body), channel)?;
            let etag = resp
                .headers
                .get("etag")
                .and_then(|v| v.to_str().ok())
                .filter(|t| is_header_safe(t))
                .map(str::to_owned);
            Ok(Lookup::Fresh {
                release: Box::new(release),
                etag,
            })
        }
        _ => Err(upstream_error(&resp)),
    }
}

fn is_header_safe(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256 && value.bytes().all(|b| (0x20..0x7f).contains(&b))
}

async fn head_fallback(client: &HttpClient, ep: &Endpoints, repo: &str) -> Result<Lookup> {
    let url = format!("{}/{repo}/releases/latest", ep.web);
    validate_hop_url(&url, ep.prefix())?;
    let resp = client
        .head(&url, &[user_agent()], Duration::from_secs(30))
        .await?;
    if !matches!(resp.status.as_u16(), 301 | 302 | 303 | 307 | 308) {
        return Err(HrnError::Tool(format!(
            "release lookup rate limited and `releases/latest` answered HTTP {}",
            resp.status.as_u16()
        )));
    }
    let location = resp
        .headers
        .get("location")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| HrnError::Tool("releases/latest redirect has no Location".to_owned()))?;
    let location = if location.starts_with('/') {
        format!("{}{location}", ep.web)
    } else {
        location.to_owned()
    };
    validate_hop_url(&location, ep.prefix())?;
    let tag = tag_from_release_location(&location, repo)?;
    Ok(Lookup::Redirected { tag, url: location })
}

/// `https://github.com/<repo>/releases/tag/<tag>` -> `<tag>`.
pub(crate) fn tag_from_release_location(location: &str, repo: &str) -> Result<String> {
    let after_scheme = location
        .split_once("://")
        .map_or(location, |(_, rest)| rest);
    let path = after_scheme
        .find('/')
        .and_then(|i| after_scheme.get(i..))
        .unwrap_or("")
        .split(['?', '#'])
        .next()
        .unwrap_or("");
    let want = format!("/{repo}/releases/tag/").to_ascii_lowercase();
    let tag = path
        .to_ascii_lowercase()
        .starts_with(&want)
        .then(|| path.get(want.len()..))
        .flatten()
        .ok_or_else(|| {
            HrnError::Tool(format!(
                "releases/latest redirected somewhere unexpected: `{location}`"
            ))
        })?;
    if release_version(tag).is_none() {
        return Err(HrnError::Tool(format!(
            "releases/latest redirected to an invalid tag: `{location}`"
        )));
    }
    Ok(tag.to_owned())
}

fn is_plain_version(v: &str) -> bool {
    release_version(v).as_deref() == Some(v)
}

fn valid_release_version(tag: &str) -> Result<String> {
    release_version(tag)
        .ok_or_else(|| HrnError::Tool("release tag is not a valid version".to_owned()))
}

/// `https://github.com/<repo>/releases/tag/<tag>`, the only release page link we hand out.
pub(crate) fn release_page_url(repo: &str, tag: &str) -> String {
    format!("https://github.com/{repo}/releases/tag/{tag}")
}

/// `url` is the GitHub release page of `<repo>` for a tag whose version is `version`.
pub(crate) fn is_release_page_url(url: &str, repo: &str, version: &str) -> bool {
    validate_update_url(url).is_ok()
        && url
            .get(.."https://github.com/".len())
            .is_some_and(|p| p.eq_ignore_ascii_case("https://github.com/"))
        && !url.contains(['?', '#'])
        && tag_from_release_location(url, repo)
            .is_ok_and(|tag| release_version(&tag).as_deref() == Some(version))
}

/// Run one lookup and fold the answer into `cache` (which the caller saves).
pub(crate) async fn refresh_cache(
    client: &HttpClient,
    ep: &Endpoints,
    repo: &str,
    channel: UpdateChannel,
    cache: &mut UpdateCache,
    now: i64,
) -> Result {
    cache.reset_if_source_changed(&format!("{repo}@{}", channel.label()));
    let etag = cache
        .latest_version
        .as_ref()
        .and(cache.etag.as_deref())
        .map(str::to_owned);
    match lookup_latest(client, ep, repo, channel, etag.as_deref()).await? {
        Lookup::Fresh { release, etag } => {
            let version = valid_release_version(&release.tag_name)?;
            cache.release_url = Some(if is_release_page_url(&release.html_url, repo, &version) {
                release.html_url
            } else {
                release_page_url(repo, &release.tag_name)
            });
            cache.latest_version = Some(version);
            cache.etag = etag;
        }
        Lookup::NotModified => {}
        Lookup::Redirected { tag, url } => {
            let version = valid_release_version(&tag)?;
            cache.release_url = Some(if is_release_page_url(&url, repo, &version) {
                url
            } else {
                release_page_url(repo, &tag)
            });
            cache.latest_version = Some(version);
        }
    }
    cache.checked_at = Some(now);
    Ok(())
}

/// The `/v1/update` body for `cache`.
pub(crate) fn status_dto(
    cache: &UpdateCache,
    current: &str,
    method: InstallMethod,
    auto_check: bool,
    exe: Option<&Path>,
) -> UpdateStatusDto {
    let latest = cache.latest_version.clone();
    let staged = cache.staged_version.as_ref().and_then(|version| {
        let path = staged_path(exe?);
        let is_file = fs::symlink_metadata(&path).is_ok_and(|m| m.is_file());
        (is_file && is_newer_version(current, version)).then(|| StagedUpdateDto {
            version: version.clone(),
            path: path.to_string_lossy().into_owned(),
        })
    });
    UpdateStatusDto {
        current: current.to_owned(),
        update_available: latest
            .as_deref()
            .is_some_and(|l| is_newer_version(current, l)),
        latest,
        release_url: cache.release_url.clone(),
        install_method: method.label().to_owned(),
        checked_at: cache.checked_at,
        staged,
        auto_check,
    }
}

/// `hrn.exe` -> `hrn.exe.new`, `hrn` -> `hrn.new`.
pub(crate) fn staged_path(exe: &Path) -> PathBuf {
    let mut raw = exe.as_os_str().to_os_string();
    raw.push(".new");
    PathBuf::from(raw)
}

/// Download the platform archive of `release`, check it against `SHA256SUMS.txt`, and extract.
pub(crate) async fn fetch_verified_binaries(
    client: &HttpClient,
    release: &ReleaseInfo,
    loopback_prefix: Option<&str>,
) -> Result<ExtractedBinaries> {
    let (os_hint, arch_hint) = current_target_triple_hints();
    let (bin_asset, sum_asset) = select_release_assets(release, os_hint, arch_hint)?;
    let sums = http_get_verified(
        client,
        &sum_asset.browser_download_url,
        MAX_META_BYTES,
        loopback_prefix,
    )
    .await?;
    let expected = parse_sha256_for_asset(&String::from_utf8_lossy(&sums), &bin_asset.name)?;
    let archive = http_get_verified(
        client,
        &bin_asset.browser_download_url,
        MAX_ASSET_BYTES,
        loopback_prefix,
    )
    .await?;
    verify_sha256(&archive, &expected)?;
    extract_release_binaries(&bin_asset.name, &archive, MAX_ASSET_BYTES)
}

/// Stage the latest release as `<exe>.new` (and `hrn-ast` beside it). The running binary is
/// never opened for writing. Returns the staged version.
pub(crate) async fn stage_latest(
    client: &HttpClient,
    ep: &Endpoints,
    repo: &str,
    channel: UpdateChannel,
    current: &str,
    exe: &Path,
) -> Result<(String, PathBuf)> {
    let url = ep.release_url(repo, channel);
    let body = http_get_verified(client, &url, MAX_META_BYTES, ep.prefix()).await?;
    let release = parse_release_response(&String::from_utf8_lossy(&body), channel)?;
    let version = valid_release_version(&release.tag_name)?;
    if !is_newer_version(current, &version) {
        return Err(HrnError::InvalidState(format!(
            "hrn v{current} is already up to date (latest: {version})"
        )));
    }
    let bins = fetch_verified_binaries(client, &release, ep.prefix()).await?;
    let target = staged_path(exe);
    write_file_replacing(&target, &bins.hrn, true)?;
    if let (Some(ast), Some(dir)) = (bins.hrn_ast, exe.parent()) {
        write_file_replacing(&staged_path(&dir.join(hrn_ast_exe_name())), &ast, true)?;
    }
    Ok((version, target))
}

/// Write `bytes` to a fresh sibling temp file and rename it over `path`.
fn write_file_replacing(path: &Path, bytes: &[u8], executable: bool) -> Result {
    if let Ok(meta) = fs::symlink_metadata(path)
        && !meta.is_file()
    {
        return Err(HrnError::Tool(format!(
            "refusing to overwrite non-regular file `{}`",
            path.display()
        )));
    }
    let parent = path
        .parent()
        .ok_or_else(|| HrnError::Tool(format!("`{}` has no parent", path.display())))?;
    let name = path
        .file_name()
        .ok_or_else(|| HrnError::Tool(format!("`{}` has no file name", path.display())))?
        .to_string_lossy();
    let seq = WRITE_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(".{name}.tmp.{}.{seq}", std::process::id()));
    let written = (|| -> std::io::Result<()> {
        let mut f = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        #[cfg(unix)]
        if executable {
            use std::os::unix::fs::PermissionsExt as _;
            f.set_permissions(fs::Permissions::from_mode(0o755))?;
        }
        #[cfg(not(unix))]
        let _ = executable;
        Ok(())
    })();
    if let Err(err) = written.and_then(|()| fs::rename(&tmp, path)) {
        let _ = fs::remove_file(&tmp);
        return Err(HrnError::Io(format!("write `{}`: {err}", path.display())));
    }
    Ok(())
}

#[cfg(test)]
#[path = "update_check_tests.rs"]
mod tests;
