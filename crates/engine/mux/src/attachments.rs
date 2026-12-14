//! Per-tab image attachments under `<data_dir>/mux-attachments/<tab_id>/att_<hex>.<ext>`.

use hrn_edge_ipc::{
    AttachmentDto, MAX_ATTACHMENT_BYTES, MAX_PROMPT_ATTACHMENTS, PromptImage, is_valid_artifact_id,
    is_valid_attachment_id, sniff_image,
};
use hrn_kernel::{HrnError, Result};
use std::fs::{self, OpenOptions};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

pub(crate) const MAX_TAB_ATTACHMENTS: usize = 64;
pub(crate) const MAX_TAB_ATTACHMENT_BYTES: u64 = 256 * 1024 * 1024;
pub(crate) const MAX_TOTAL_ATTACHMENT_BYTES: u64 = 1024 * 1024 * 1024;
const EXTS: [&str; 4] = ["png", "jpg", "gif", "webp"];

/// Held from the usage check to the write so parallel uploads cannot pass the caps together.
static STORE: Mutex<()> = Mutex::new(());

fn root_dir(data_dir: &Path) -> PathBuf {
    data_dir.join("mux-attachments")
}

pub(crate) fn tab_dir(data_dir: &Path, tab_id: &str) -> Result<PathBuf> {
    if !is_valid_artifact_id(tab_id) {
        return Err(HrnError::Config(format!("invalid tab id `{tab_id}`")));
    }
    Ok(root_dir(data_dir).join(tab_id))
}

pub(crate) struct Caps {
    tab_files: usize,
    tab_bytes: u64,
    total_bytes: u64,
}

const CAPS: Caps = Caps {
    tab_files: MAX_TAB_ATTACHMENTS,
    tab_bytes: MAX_TAB_ATTACHMENT_BYTES,
    total_bytes: MAX_TOTAL_ATTACHMENT_BYTES,
};

/// Validate and store `bytes` for `tab_id`.
pub(crate) fn store(data_dir: &Path, tab_id: &str, bytes: &[u8]) -> Result<AttachmentDto> {
    store_capped(data_dir, tab_id, bytes, &CAPS)
}

fn store_capped(data_dir: &Path, tab_id: &str, bytes: &[u8], caps: &Caps) -> Result<AttachmentDto> {
    if bytes.len() > MAX_ATTACHMENT_BYTES {
        return Err(HrnError::Config(format!(
            "attachment is larger than {} MiB",
            MAX_ATTACHMENT_BYTES / (1024 * 1024)
        )));
    }
    let (mime, ext) = sniff_image(bytes).ok_or_else(|| {
        HrnError::Config("attachment must be a PNG, JPEG, GIF or WebP image".to_owned())
    })?;
    let dir = tab_dir(data_dir, tab_id)?;
    let _held = STORE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    fs::create_dir_all(&dir)?;
    if fs::symlink_metadata(&dir)?.file_type().is_symlink() {
        return Err(HrnError::Config(
            "attachment directory is a link".to_owned(),
        ));
    }
    let size = bytes.len() as u64;
    let (count, total) = usage(&dir)?;
    if count >= caps.tab_files || total.saturating_add(size) > caps.tab_bytes {
        return Err(HrnError::InvalidState(
            "this tab has too many attachments; close it or start a new one".to_owned(),
        ));
    }
    if total_usage(&root_dir(data_dir))?.saturating_add(size) > caps.total_bytes {
        return Err(HrnError::InvalidState(
            "attachments use too much disk; close some tabs first".to_owned(),
        ));
    }
    let mut token = hrn_edge_ipc::auth::generate_token()?;
    token.truncate(32);
    let id = format!("att_{token}");
    let path = dir.join(format!("{id}.{ext}"));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(AttachmentDto {
        id,
        mime: mime.to_owned(),
        bytes: bytes.len() as u64,
        path: path.display().to_string(),
    })
}

/// Resolve the ids a prompt references, in order.
pub(crate) fn resolve(data_dir: &Path, tab_id: &str, ids: &[String]) -> Result<Vec<PromptImage>> {
    if ids.len() > MAX_PROMPT_ATTACHMENTS {
        return Err(HrnError::Config(format!(
            "a prompt takes at most {MAX_PROMPT_ATTACHMENTS} attachments"
        )));
    }
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let dir = tab_dir(data_dir, tab_id)?;
    let root = fs::canonicalize(&dir)
        .map_err(|_| HrnError::NotFound(format!("no attachments on tab `{tab_id}`")))?;
    let mut out: Vec<PromptImage> = Vec::with_capacity(ids.len());
    for id in ids {
        if !is_valid_attachment_id(id) {
            return Err(HrnError::Config(format!("invalid attachment id `{id}`")));
        }
        if out.iter().any(|img| &img.id == id) {
            continue;
        }
        out.push(resolve_one(&dir, &root, id)?);
    }
    Ok(out)
}

fn resolve_one(dir: &Path, root: &Path, id: &str) -> Result<PromptImage> {
    for ext in EXTS {
        let path = dir.join(format!("{id}.{ext}"));
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.file_type().is_file() {
            return Err(HrnError::Config(format!("attachment `{id}` is not a file")));
        }
        let canon = fs::canonicalize(&path)?;
        if canon.parent() != Some(root) {
            return Err(HrnError::Config(format!(
                "attachment `{id}` escapes its tab"
            )));
        }
        let head = read_head(&canon)?;
        let (mime, sniffed_ext) = sniff_image(&head)
            .ok_or_else(|| HrnError::Config(format!("attachment `{id}` is not an image")))?;
        if sniffed_ext != ext {
            return Err(HrnError::Config(format!("attachment `{id}` changed type")));
        }
        return Ok(PromptImage {
            id: id.to_owned(),
            mime: mime.to_owned(),
            path,
        });
    }
    Err(HrnError::NotFound(format!("unknown attachment `{id}`")))
}

fn read_head(path: &Path) -> Result<Vec<u8>> {
    use std::io::Read as _;
    let mut head = Vec::with_capacity(12);
    fs::File::open(path)?.take(12).read_to_end(&mut head)?;
    Ok(head)
}

fn usage(dir: &Path) -> Result<(usize, u64)> {
    let mut count = 0usize;
    let mut total = 0u64;
    for entry in fs::read_dir(dir)? {
        let meta = entry?.metadata()?;
        if meta.is_file() {
            count += 1;
            total = total.saturating_add(meta.len());
        }
    }
    Ok((count, total))
}

fn total_usage(root: &Path) -> Result<u64> {
    let Ok(entries) = fs::read_dir(root) else {
        return Ok(0);
    };
    let mut total = 0u64;
    for entry in entries.flatten() {
        if entry.file_type().is_ok_and(|t| t.is_dir()) {
            total = total.saturating_add(usage(&entry.path())?.1);
        }
    }
    Ok(total)
}

/// Drop a tab's attachments; a fresh tab must not inherit files from an earlier one with its id.
pub(crate) fn remove_tab_dir(data_dir: &Path, tab_id: &str) {
    if let Ok(dir) = tab_dir(data_dir, tab_id) {
        let _held = STORE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = fs::remove_dir_all(dir);
    }
}

/// Remove every tab directory not in `keep`, e.g. what a stopped or crashed daemon left behind.
pub(crate) fn sweep(data_dir: &Path, keep: &dyn Fn(&str) -> bool) {
    let Ok(entries) = fs::read_dir(root_dir(data_dir)) else {
        return;
    };
    let _held = STORE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for entry in entries.flatten() {
        let name = entry.file_name();
        if name.to_str().is_some_and(keep) {
            continue;
        }
        let path = entry.path();
        let _ = match entry.file_type() {
            Ok(t) if t.is_dir() => fs::remove_dir_all(&path),
            _ => fs::remove_file(&path),
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PNG: &[u8] = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR";

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "hrn-att-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("mkdir");
        dir
    }

    #[test]
    fn store_names_files_by_random_ascii_id_and_sniffed_type() {
        let data = scratch("store");
        let a = store(&data, "tab_1", PNG).expect("png");
        let b = store(&data, "tab_1", b"\xFF\xD8\xFF\xE0jfif").expect("jpeg");
        assert!(is_valid_attachment_id(&a.id));
        assert_ne!(a.id, b.id);
        assert_eq!(a.mime, "image/png");
        assert!(a.path.ends_with(&format!("{}.png", a.id)));
        assert!(b.path.ends_with(&format!("{}.jpg", b.id)));
        assert_eq!(
            Path::new(&a.path).parent(),
            Some(data.join("mux-attachments").join("tab_1").as_path())
        );
        let _ = fs::remove_dir_all(&data);
    }

    #[test]
    fn parallel_uploads_cannot_pass_the_tab_cap_together() {
        let data = scratch("race");
        let caps = Caps {
            tab_files: 4,
            tab_bytes: u64::MAX,
            total_bytes: u64::MAX,
        };
        let ok = std::thread::scope(|s| {
            let runs: Vec<_> = (0..32)
                .map(|_| s.spawn(|| store_capped(&data, "tab_1", PNG, &caps).is_ok()))
                .collect();
            runs.into_iter()
                .filter_map(|h| h.join().ok())
                .filter(|ok| *ok)
                .count()
        });
        assert_eq!(ok, 4);
        assert_eq!(
            usage(&data.join("mux-attachments").join("tab_1"))
                .expect("usage")
                .0,
            4
        );
        let _ = fs::remove_dir_all(&data);
    }

    #[test]
    fn the_global_cap_spans_tabs() {
        let data = scratch("global");
        let size = PNG.len() as u64;
        let caps = Caps {
            tab_files: 64,
            tab_bytes: u64::MAX,
            total_bytes: 3 * size,
        };
        store_capped(&data, "tab_1", PNG, &caps).expect("1");
        store_capped(&data, "tab_1", PNG, &caps).expect("2");
        store_capped(&data, "tab_2", PNG, &caps).expect("3");
        let err = store_capped(&data, "tab_3", PNG, &caps).expect_err("over the global cap");
        assert!(err.to_string().contains("too much disk"), "{err}");
        let _ = fs::remove_dir_all(&data);
    }

    #[test]
    fn sweep_keeps_only_live_tabs_and_remove_tab_dir_resets_a_slot() {
        let data = scratch("sweep");
        for tab in ["tab_0", "tab_1", "tab_7"] {
            store(&data, tab, PNG).expect("store");
        }
        fs::write(data.join("mux-attachments").join("stray.png"), PNG).expect("stray");
        sweep(&data, &|name| name == "tab_1");
        let left: Vec<String> = fs::read_dir(data.join("mux-attachments"))
            .expect("root")
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(left, ["tab_1"]);
        remove_tab_dir(&data, "tab_1");
        assert!(!data.join("mux-attachments").join("tab_1").exists());
        remove_tab_dir(&data, "..");
        assert!(data.exists());
        let _ = fs::remove_dir_all(&data);
    }

    #[test]
    fn store_rejects_non_images_oversize_and_bad_tab_ids() {
        let data = scratch("reject");
        assert!(store(&data, "tab_1", b"MZ\x90\0not an image").is_err());
        assert!(store(&data, "tab_1", b"").is_err());
        let mut big = PNG.to_vec();
        big.resize(MAX_ATTACHMENT_BYTES + 1, 0);
        assert!(store(&data, "tab_1", &big).is_err());
        for bad in ["..", "../x", "a/b", "a\\b", ".hidden", ""] {
            assert!(store(&data, bad, PNG).is_err(), "{bad}");
        }
        assert!(
            !data
                .join("mux-attachments")
                .join("tab_1")
                .read_dir()
                .is_ok_and(|mut d| d.next().is_some())
        );
        let _ = fs::remove_dir_all(&data);
    }

    #[test]
    fn store_enforces_the_per_tab_count_cap() {
        let data = scratch("cap");
        for _ in 0..MAX_TAB_ATTACHMENTS {
            store(&data, "tab_1", PNG).expect("under cap");
        }
        assert!(store(&data, "tab_1", PNG).is_err());
        store(&data, "tab_2", PNG).expect("other tab is separate");
        let _ = fs::remove_dir_all(&data);
    }

    #[test]
    fn resolve_checks_ids_tab_scope_and_count() {
        let data = scratch("resolve");
        let a = store(&data, "tab_1", PNG).expect("store");
        let got = resolve(&data, "tab_1", &[a.id.clone(), a.id.clone()]).expect("resolve");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].mime, "image/png");
        assert!(got[0].marker().starts_with("[image: "));

        assert!(matches!(
            resolve(&data, "tab_2", std::slice::from_ref(&a.id)),
            Err(HrnError::NotFound(_))
        ));
        for bad in [
            "att_../../x",
            "att_0123",
            "ATT_0123456789abcdef0123456789abcdef",
            "att_0123456789ABCDEF0123456789abcdef",
        ] {
            assert!(
                matches!(
                    resolve(&data, "tab_1", &[bad.to_owned()]),
                    Err(HrnError::Config(_))
                ),
                "{bad}"
            );
        }
        let missing = "att_00000000000000000000000000000000".to_owned();
        assert!(matches!(
            resolve(&data, "tab_1", &[missing]),
            Err(HrnError::NotFound(_))
        ));
        let many = vec![a.id; MAX_PROMPT_ATTACHMENTS + 1];
        assert!(resolve(&data, "tab_1", &many).is_err());
        let _ = fs::remove_dir_all(&data);
    }

    #[test]
    fn resolve_refuses_a_swapped_file_and_a_directory() {
        let data = scratch("swap");
        let a = store(&data, "tab_1", PNG).expect("store");
        fs::write(&a.path, b"#!/bin/sh\necho hi\n").expect("overwrite");
        assert!(resolve(&data, "tab_1", std::slice::from_ref(&a.id)).is_err());

        let dir_id = "att_11111111111111111111111111111111";
        fs::create_dir(
            data.join("mux-attachments")
                .join("tab_1")
                .join(format!("{dir_id}.png")),
        )
        .expect("mkdir");
        assert!(resolve(&data, "tab_1", &[dir_id.to_owned()]).is_err());
        let _ = fs::remove_dir_all(&data);
    }

    #[cfg(unix)]
    #[test]
    fn resolve_refuses_symlinks() {
        let data = scratch("link");
        let outside = data.join("secret.png");
        fs::write(&outside, PNG).expect("write");
        let dir = data.join("mux-attachments").join("tab_1");
        fs::create_dir_all(&dir).expect("mkdir");
        let id = "att_22222222222222222222222222222222";
        std::os::unix::fs::symlink(&outside, dir.join(format!("{id}.png"))).expect("symlink");
        assert!(resolve(&data, "tab_1", &[id.to_owned()]).is_err());
        let _ = fs::remove_dir_all(&data);
    }

    #[cfg(windows)]
    #[test]
    fn resolve_refuses_symlinks() {
        let data = scratch("link");
        let outside = data.join("secret.png");
        fs::write(&outside, PNG).expect("write");
        let dir = data.join("mux-attachments").join("tab_1");
        fs::create_dir_all(&dir).expect("mkdir");
        let id = "att_22222222222222222222222222222222";
        if std::os::windows::fs::symlink_file(&outside, dir.join(format!("{id}.png"))).is_err() {
            // Creating symlinks needs Developer Mode or admin on Windows.
            return;
        }
        assert!(resolve(&data, "tab_1", &[id.to_owned()]).is_err());
        let _ = fs::remove_dir_all(&data);
    }

    #[test]
    fn markers_follow_the_prompt_one_per_line() {
        let img = |id: &str| PromptImage {
            id: id.to_owned(),
            mime: "image/png".to_owned(),
            path: PathBuf::from(format!("/d/{id}.png")),
        };
        let imgs = [img("a"), img("b")];
        assert_eq!(
            hrn_edge_ipc::prompt_with_image_markers("look", &imgs),
            "look\n[image: /d/a.png]\n[image: /d/b.png]"
        );
        assert_eq!(
            hrn_edge_ipc::prompt_with_image_markers("", &imgs[..1]),
            "[image: /d/a.png]"
        );
    }
}
