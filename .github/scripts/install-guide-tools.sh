#!/usr/bin/env bash
# Installs the tools that build and check the guide (docs/guide) from their GitHub
# releases, checked against pinned SHA-256 sums, into $RUNNER_TEMP/bin, and adds that to
# the job's PATH. Linux x86_64 runners only. Used by ci.yml (mdbook, lychee and rumdl)
# and pages.yml (mdbook), so both build the guide with the same mdBook.
#
#   install-guide-tools.sh mdbook|lychee|rumdl...
set -euo pipefail
[ "$(uname -s)-$(uname -m)" = Linux-x86_64 ] || {
  echo "install-guide-tools: Linux x86_64 only" >&2
  exit 1
}
bin="$RUNNER_TEMP/bin"
mkdir -p "$bin"
cd "$RUNNER_TEMP"
for tool in "$@"; do
  case "$tool" in
    mdbook)
      archive=mdbook-v0.5.4-x86_64-unknown-linux-gnu.tar.gz
      url=https://github.com/rust-lang/mdBook/releases/download/v0.5.4/$archive
      sum=3f28de05dafca9d0f2eab99c662116b0e37b89b1d96a08f8f430b9eeae958cd7
      member=mdbook strip=0 ;;
    lychee)
      archive=lychee-x86_64-unknown-linux-gnu.tar.gz
      url=https://github.com/lycheeverse/lychee/releases/download/lychee-v0.24.2/$archive
      sum=1f4e0ef7f6554a6ed33dd7ac144fb2e1bbed98598e7af973042fc5cd43951c9a
      member=lychee-x86_64-unknown-linux-gnu/lychee strip=1 ;;
    rumdl)
      # Markdown lint (.rumdl.toml); use the same version locally (CONTRIBUTING.md).
      archive=rumdl-v0.3.10-x86_64-unknown-linux-musl.tar.gz
      url=https://github.com/rvben/rumdl/releases/download/v0.3.10/$archive
      sum=ecd0a42518ccf38943d5f80db6e866954b5bd64780d4651eda1a9c731ae6fdc8
      member=rumdl strip=0 ;;
    *) echo "install-guide-tools: unknown tool $tool" >&2; exit 1 ;;
  esac
  curl --proto '=https' --tlsv1.2 -fsSLO "$url"
  echo "$sum  $archive" | shasum -a 256 -c -
  tar -xzf "$archive" -C "$bin" --strip-components="$strip" "$member"
  "$bin/$tool" --version
done
echo "$bin" >> "$GITHUB_PATH"
