//! `/v1/update*`: release check and staging served on the loopback admin API only.
//!
//! The phone listener and tunnel dispatch `/api/*` through their own route table, which has no
//! update routes, so these are reachable only with the daemon bearer token on `127.0.0.1`.

use crate::http_util::{HeaderProfile, RespBody, err_to_response, json_error, json_ok};
use hrn_kernel::{BoxFuture, HrnError};
use http::{Method, Response, StatusCode};
use serde::{Deserialize, Serialize};

const PROFILE: HeaderProfile = HeaderProfile::Loopback;

/// A verified binary written next to the running executable, waiting for a restart.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedUpdateDto {
    /// Version of the staged binary, without a leading `v`.
    pub version: String,
    /// Absolute path of `hrn.exe.new` / `hrn.new`.
    pub path: String,
}

/// Body of `GET /v1/update`, `POST /v1/update/check` and `POST /v1/update/stage`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateStatusDto {
    /// Running daemon version.
    pub current: String,
    /// Latest published version, `null` until the first successful check.
    pub latest: Option<String>,
    /// `latest` is newer than `current`.
    pub update_available: bool,
    /// Release page of `latest`.
    pub release_url: Option<String>,
    /// `standalone`, `scoop`, `homebrew`, `winget`, `cargo` or `unknown`.
    pub install_method: String,
    /// Unix seconds of the last successful check.
    pub checked_at: Option<i64>,
    /// Staged binary, if one is waiting.
    pub staged: Option<StagedUpdateDto>,
    /// Background checks are enabled (`[update] auto_check` and no `HRN_NO_UPDATE_CHECK`).
    pub auto_check: bool,
}

/// 409 body of `POST /v1/update/stage` on a package-manager install.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedInstallError {
    /// Always `managed_install`.
    pub error: String,
    /// Command that updates this install, e.g. `scoop update hrn`.
    pub command: String,
}

/// Why `stage` did not stage anything.
#[derive(Debug)]
pub enum StageError {
    /// A package manager owns the binary; `command` updates it.
    Managed {
        /// Package-manager update command.
        command: String,
    },
    /// Network, verification or filesystem failure.
    Failed(HrnError),
}

impl From<HrnError> for StageError {
    fn from(err: HrnError) -> Self {
        Self::Failed(err)
    }
}

/// Update service implemented by the `hrn` binary.
pub trait UpdateBackend: Send + Sync + 'static {
    /// Cached status, no network.
    fn status(&self) -> BoxFuture<hrn_kernel::Result<UpdateStatusDto>>;
    /// Query the latest release now, ignoring the background interval.
    fn check(&self) -> BoxFuture<hrn_kernel::Result<UpdateStatusDto>>;
    /// Download, verify and write the new binary as `<exe>.new`.
    fn stage(&self) -> BoxFuture<Result<UpdateStatusDto, StageError>>;
}

/// Route `/v1/update`, `/v1/update/check` and `/v1/update/stage` (caller already checked auth).
pub async fn handle_update_request(
    backend: Option<&dyn UpdateBackend>,
    method: &Method,
    segs: &[&str],
) -> Response<RespBody> {
    let Some(backend) = backend else {
        return json_error(
            PROFILE,
            StatusCode::NOT_IMPLEMENTED,
            "update checks are not enabled on this daemon",
        );
    };
    let reply = match (method, segs) {
        (&Method::GET, ["v1", "update"]) => backend.status().await,
        (&Method::POST, ["v1", "update", "check"]) => backend.check().await,
        (&Method::POST, ["v1", "update", "stage"]) => {
            return match backend.stage().await {
                Ok(dto) => json_ok(PROFILE, StatusCode::OK, &dto),
                Err(StageError::Managed { command }) => json_ok(
                    PROFILE,
                    StatusCode::CONFLICT,
                    &ManagedInstallError {
                        error: "managed_install".to_owned(),
                        command,
                    },
                ),
                Err(StageError::Failed(err)) => err_to_response(PROFILE, &err),
            };
        }
        _ => return json_error(PROFILE, StatusCode::NOT_FOUND, "unknown update route"),
    };
    match reply {
        Ok(dto) => json_ok(PROFILE, StatusCode::OK, &dto),
        Err(err) => err_to_response(PROFILE, &err),
    }
}
