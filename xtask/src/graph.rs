//! Star-around-kernel dependency graph validation for `hrn`: modules depend on the kernel and edge
//! crates only, never on each other or on engine crates; engine crates (`crates/engine/*`) sit
//! above kernel, harness, and edge without touching frontends or modules; and external crates live
//! in edge, engine, front, bin, and xtask (kernel and harness keep serde for the wire IR).

use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Layer {
    Kernel,
    Harness,
    Edge,
    Engine,
    Front,
    Module,
    Bin,
    Xtask,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DepKind {
    Normal,
    Dev,
    Build,
}

impl DepKind {
    fn from_cargo(kind: Option<&str>) -> Self {
        match kind {
            Some("dev") => Self::Dev,
            Some("build") => Self::Build,
            _ => Self::Normal,
        }
    }

    const fn label(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Dev => "dev",
            Self::Build => "build",
        }
    }
}

#[derive(Debug)]
pub(crate) struct Dep {
    pub(crate) name: String,
    pub(crate) kind: DepKind,
}

#[derive(Debug)]
pub(crate) struct Package {
    pub(crate) name: String,
    pub(crate) layer: Layer,
    pub(crate) deps: Vec<Dep>,
}

#[derive(Deserialize)]
struct CargoMetadata {
    packages: Vec<RawPackage>,
}

#[derive(Deserialize)]
struct RawPackage {
    name: String,
    manifest_path: String,
    dependencies: Vec<RawDep>,
}

#[derive(Deserialize)]
struct RawDep {
    name: String,
    #[serde(default)]
    kind: Option<String>,
}

pub(crate) fn parse_metadata(root: &Path, json: &[u8]) -> Result<Vec<Package>, String> {
    let meta: CargoMetadata =
        serde_json::from_slice(json).map_err(|err| format!("parse cargo metadata: {err}"))?;
    let mut out = Vec::with_capacity(meta.packages.len());
    for raw in meta.packages {
        let layer = classify(root, Path::new(&raw.manifest_path))?;
        let deps = raw
            .dependencies
            .into_iter()
            .map(|d| Dep {
                kind: DepKind::from_cargo(d.kind.as_deref()),
                name: d.name,
            })
            .collect();
        out.push(Package {
            name: raw.name,
            layer,
            deps,
        });
    }
    Ok(out)
}

fn classify(root: &Path, manifest: &Path) -> Result<Layer, String> {
    let rel = manifest
        .strip_prefix(root)
        .unwrap_or(manifest)
        .to_string_lossy()
        .replace('\\', "/");
    if rel.starts_with("crates/kernel/") {
        Ok(Layer::Kernel)
    } else if rel.starts_with("crates/harness/") {
        Ok(Layer::Harness)
    } else if rel.starts_with("crates/edge/") {
        Ok(Layer::Edge)
    } else if rel.starts_with("crates/engine/") {
        Ok(Layer::Engine)
    } else if rel.starts_with("crates/front/") {
        Ok(Layer::Front)
    } else if rel.starts_with("crates/modules/") {
        Ok(Layer::Module)
    } else if rel.starts_with("crates/bins/") {
        Ok(Layer::Bin)
    } else if rel.starts_with("xtask/") {
        Ok(Layer::Xtask)
    } else {
        Err(format!("unclassified workspace crate at `{rel}`"))
    }
}

pub(crate) fn check(packages: &[Package], allow: &BTreeSet<String>, errors: &mut Vec<String>) {
    let layers: BTreeMap<&str, Layer> = packages
        .iter()
        .map(|p| (p.name.as_str(), p.layer))
        .collect();

    for pkg in packages {
        for dep in &pkg.deps {
            if let Some(&dep_layer) = layers.get(dep.name.as_str()) {
                check_internal_edge(pkg, dep, dep_layer, errors);
            } else {
                check_external_dep(pkg, dep, allow, errors);
            }
        }
    }
}

fn check_internal_edge(pkg: &Package, dep: &Dep, dep_layer: Layer, errors: &mut Vec<String>) {
    let allowed = match pkg.layer {
        Layer::Kernel | Layer::Xtask => false,
        Layer::Harness => dep_layer == Layer::Kernel,
        Layer::Edge => matches!(dep_layer, Layer::Kernel | Layer::Edge),
        Layer::Engine => matches!(
            dep_layer,
            Layer::Kernel | Layer::Edge | Layer::Harness | Layer::Engine
        ),
        Layer::Front => matches!(dep_layer, Layer::Kernel) || dep.name == "hrn-edge-ipc",
        Layer::Module => matches!(dep_layer, Layer::Kernel | Layer::Edge),
        Layer::Bin => {
            dep_layer != Layer::Xtask && (dep_layer != Layer::Bin || dep.kind == DepKind::Dev)
        }
    };
    if !allowed {
        errors.push(format!(
            "forbidden internal {} dependency: `{}` ({:?}) -> `{}` ({dep_layer:?})",
            dep.kind.label(),
            pkg.name,
            pkg.layer,
            dep.name,
        ));
    }
}

fn check_external_dep(
    pkg: &Package,
    dep: &Dep,
    allow: &BTreeSet<String>,
    errors: &mut Vec<String>,
) {
    if !allow.contains(dep.name.as_str()) {
        errors.push(format!(
            "external {} dependency `{}` in `{}` is not listed in deps.allow",
            dep.kind.label(),
            dep.name,
            pkg.name,
        ));
    }
    let ext_ok = match pkg.layer {
        Layer::Kernel | Layer::Harness => matches!(dep.name.as_str(), "serde" | "serde_json"),
        // Modules reach serde, serde_json and tokio through the kernel and `hrn-edge-rt`
        // re-exports, so no external normal/build dependencies are permitted directly in module
        // crates. Only `tokio` is permitted in `[dev-dependencies]` for `#[tokio::test]`.
        Layer::Module => dep.kind == DepKind::Dev && dep.name == "tokio",
        Layer::Edge | Layer::Engine | Layer::Front | Layer::Bin | Layer::Xtask => true,
    };
    if !ext_ok {
        errors.push(format!(
            "external {} dependency `{}` is forbidden in `{}` ({:?})",
            dep.kind.label(),
            dep.name,
            pkg.name,
            pkg.layer,
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allow_set(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|s| (*s).to_owned()).collect()
    }

    fn pkg(name: &str, layer: Layer, deps: &[(&str, DepKind)]) -> Package {
        Package {
            name: name.to_owned(),
            layer,
            deps: deps
                .iter()
                .map(|(n, kind)| Dep {
                    name: (*n).to_owned(),
                    kind: *kind,
                })
                .collect(),
        }
    }

    #[test]
    fn dev_and_build_deps_enforce_allowlist_and_layer_boundaries() {
        let allow = allow_set(&["tokio", "serde_json"]);
        let packages = vec![
            pkg(
                "hrn-mod-a",
                Layer::Module,
                &[
                    ("tokio", DepKind::Dev),
                    ("serde_json", DepKind::Dev),
                    ("sneaky", DepKind::Dev),
                    ("hrn-mod-b", DepKind::Dev),
                ],
            ),
            pkg("hrn-mod-b", Layer::Module, &[("tokio", DepKind::Normal)]),
            pkg(
                "hrn",
                Layer::Bin,
                &[("hrn-relay", DepKind::Dev), ("unlisted", DepKind::Build)],
            ),
            pkg("hrn-relay", Layer::Bin, &[("hrn", DepKind::Normal)]),
        ];
        let mut errors = Vec::new();
        check(&packages, &allow, &mut errors);

        assert!(
            errors
                .iter()
                .any(|e| e
                    .contains("external dev dependency `serde_json` is forbidden in `hrn-mod-a`")),
            "{errors:?}"
        );
        assert!(
            errors.iter().any(
                |e| e.contains("external dev dependency `sneaky` in `hrn-mod-a` is not listed")
            ),
            "{errors:?}"
        );
        assert!(
            errors.iter().any(|e| e.contains(
                "forbidden internal dev dependency: `hrn-mod-a` (Module) -> `hrn-mod-b`"
            )),
            "{errors:?}"
        );
        assert!(
            errors
                .iter()
                .any(|e| e
                    .contains("external normal dependency `tokio` is forbidden in `hrn-mod-b`")),
            "{errors:?}"
        );
        assert!(
            errors
                .iter()
                .any(|e| e.contains("external build dependency `unlisted` in `hrn` is not listed")),
            "{errors:?}"
        );
        assert!(
            errors
                .iter()
                .any(|e| e
                    .contains("forbidden internal normal dependency: `hrn-relay` (Bin) -> `hrn`")),
            "{errors:?}"
        );
        assert!(
            !errors
                .iter()
                .any(|e| e.contains("`hrn` (Bin) -> `hrn-relay`")),
            "Bin -> Bin dev-dependency must be permitted: {errors:?}"
        );
        assert!(
            !errors
                .iter()
                .any(|e| e.contains("external dev dependency `tokio`")),
            "Module dev-dependency on tokio for #[tokio::test] must be permitted: {errors:?}"
        );
    }

    #[test]
    fn engine_layer_allows_kernel_edge_harness_engine_and_forbids_front_module_bin() {
        let allow = allow_set(&["tokio", "serde_json"]);
        let packages = vec![
            pkg("hrn-kernel", Layer::Kernel, &[]),
            pkg(
                "hrn-harness",
                Layer::Harness,
                &[("hrn-kernel", DepKind::Normal)],
            ),
            pkg(
                "hrn-edge-ipc",
                Layer::Edge,
                &[("hrn-kernel", DepKind::Normal)],
            ),
            pkg(
                "hrn-agents",
                Layer::Engine,
                &[
                    ("hrn-kernel", DepKind::Normal),
                    ("hrn-edge-ipc", DepKind::Normal),
                    ("tokio", DepKind::Normal),
                ],
            ),
            pkg(
                "hrn-mux",
                Layer::Engine,
                &[
                    ("hrn-kernel", DepKind::Normal),
                    ("hrn-harness", DepKind::Normal),
                    ("hrn-edge-ipc", DepKind::Normal),
                    ("hrn-agents", DepKind::Normal),
                    ("hrn-tui", DepKind::Normal),
                    ("hrn-mod-fs", DepKind::Normal),
                    ("hrn", DepKind::Normal),
                ],
            ),
            pkg("hrn-tui", Layer::Front, &[("hrn-mux", DepKind::Normal)]),
            pkg(
                "hrn-mod-fs",
                Layer::Module,
                &[("hrn-agents", DepKind::Normal)],
            ),
            pkg("hrn", Layer::Bin, &[("hrn-mux", DepKind::Normal)]),
        ];
        let mut errors = Vec::new();
        check(&packages, &allow, &mut errors);

        assert!(
            errors
                .iter()
                .any(|e| e.contains("`hrn-mux` (Engine) -> `hrn-tui` (Front)")),
            "{errors:?}"
        );
        assert!(
            errors
                .iter()
                .any(|e| e.contains("`hrn-mux` (Engine) -> `hrn-mod-fs` (Module)")),
            "{errors:?}"
        );
        assert!(
            errors
                .iter()
                .any(|e| e.contains("`hrn-mux` (Engine) -> `hrn` (Bin)")),
            "{errors:?}"
        );
        assert!(
            errors
                .iter()
                .any(|e| e.contains("`hrn-tui` (Front) -> `hrn-mux` (Engine)")),
            "{errors:?}"
        );
        assert!(
            errors
                .iter()
                .any(|e| e.contains("`hrn-mod-fs` (Module) -> `hrn-agents` (Engine)")),
            "{errors:?}"
        );
        assert_eq!(
            errors.len(),
            5,
            "Engine -> Kernel/Edge/Harness/Engine and Bin -> Engine must all be allowed: {errors:?}"
        );
    }
}
