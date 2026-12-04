#!/usr/bin/env bash
# Organization: Data in Peta
# Author: Arpana Shrivastva
# Builds server, storage and client for Linux and Windows into dist/ and
# bundles the runtime dependencies (FUSE 3 / WinFsp) with install scripts.
set -euo pipefail
cd "$(dirname "$0")/.."

VERSION="${VERSION:-$(git describe --tags --dirty 2>/dev/null || echo "$(cat VERSION)-dev")}"
COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo none)"
LDFLAGS="-s -w -X storage-tunnel/internal/version.Version=${VERSION} -X storage-tunnel/internal/version.Commit=${COMMIT}"
# Binaries accept only updates signed with this key (scripts/release.sh).
if [[ -f packaging/release.pub ]]; then
  LDFLAGS="${LDFLAGS} -X storage-tunnel/internal/update.PublicKey=$(tr -d '[:space:]' < packaging/release.pub)"
fi

echo "Data in Peta - tunnel-storage build ${VERSION} (commit ${COMMIT})"

./scripts/fetch-deps.sh

targets=("linux/amd64" "linux/arm64" "windows/amd64")
for t in "${targets[@]}"; do
  os="${t%/*}"; arch="${t#*/}"
  ext=""; [[ "$os" == "windows" ]] && ext=".exe"
  dir="dist/${os}-${arch}"
  for bin in server storage client; do
    # The relay only targets Linux.
    [[ "$bin" == "server" && "$os" != "linux" ]] && continue
    echo "building ${dir}/${bin}${ext}"
    CGO_ENABLED=0 GOOS="$os" GOARCH="$arch" go build -trimpath -ldflags "$LDFLAGS" -o "${dir}/${bin}${ext}" "./cmd/${bin}"
  done

  rm -rf "${dir}/deps"
  mkdir -p "${dir}/deps"
  cp -r "deps/${os}/${arch}/." "${dir}/deps/"
  if [[ "$os" == "windows" ]]; then
    cp scripts/install-deps.cmd "${dir}/"
  else
    install -m 755 scripts/install-deps.sh "${dir}/"
  fi
done
