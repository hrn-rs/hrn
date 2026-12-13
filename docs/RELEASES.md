# Releases

Pushing a `v*` tag runs [`.github/workflows/release.yml`](../.github/workflows/release.yml), which builds the binaries and attaches them to the GitHub Release of that tag. If the release does not exist yet it is created with empty notes; an existing release keeps its notes and gets its assets replaced.

## Assets

| Asset | Target | Runner |
| --- | --- | --- |
| `hrn-x86_64-pc-windows-msvc.zip` | Windows x64 | `windows-latest` |
| `hrn-x86_64-unknown-linux-gnu.tar.gz` | Linux x64, glibc 2.35+ | `ubuntu-22.04` |
| `hrn-aarch64-apple-darwin.tar.gz` | macOS Apple silicon | `macos-latest` |
| `SHA256SUMS.txt` | `sha256sum` output, `<hex>  <asset>` per archive | |

Each archive holds `hrn`, `hrn-ast` (`.exe` on Windows), `LICENSE` and `README.md` at its root, with no directory prefix. Names carry no version, so `https://github.com/hrn-rs/hrn/releases/latest/download/<asset>` always points at the newest stable release.

The scheme must keep matching three consumers:

- `hrn update` (`crates/bins/harness/src/update.rs`): picks the first non-checksum asset whose name contains the OS (`windows`, `linux`, `darwin`/`macos`/`apple`) and the arch (`x86_64`/`amd64`, `aarch64`/`arm64`), takes its digest from `SHA256SUMS.txt`, and extracts `hrn` and `hrn-ast` from the archive root or one directory below it. `update_selects_published_release_assets` in `update_tests.rs` pins these names.
- [`install.sh`](../install.sh) and [`install.ps1`](../install.ps1): download `<base>/hrn-<target>.<ext>` and `<base>/SHA256SUMS.txt` by exact name.

A new target needs a matrix entry in `release.yml`, a target case in both installers, and a row here. The checksum job expects exactly three archives; raise that count with the matrix.

## Dry run

A pull request that touches `release.yml`, `install.sh` or `install.ps1` runs the workflow in dry mode, and so does `gh workflow run release.yml --ref <branch>` (once the workflow is on `main`): it builds and checksums everything and keeps the files as workflow artifacts for 7 days, without touching any release. Publishing from a manual run needs `-f publish=true -f tag=vX.Y.Z` with an existing tag.

## Cutting a release

1. Bump `[workspace.package] version` in `Cargo.toml`, run `cargo update --workspace`, merge.
2. `git tag -a vX.Y.Z -m "hrn vX.Y.Z" <merged commit>` and push the tag.
3. `gh release create vX.Y.Z --verify-tag --notes-file <notes>` while the build runs, or edit the notes afterwards.
4. `gh run watch --exit-status` on the release run, then check the four assets on the release page.
