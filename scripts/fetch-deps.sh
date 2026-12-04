#!/usr/bin/env bash
# Organization: Data in Peta
# Author: Arpana Shrivastva
# Downloads the runtime dependencies bundled into dist/ by build.sh:
#   Linux:   FUSE 3 (fusermount3 + libfuse3) for Debian 11/12/13, amd64 + arm64
#   Windows: WinFsp (the Windows FUSE driver)
# Files are cached in deps/ and verified against pinned SHA-256 sums.
set -euo pipefail
cd "$(dirname "$0")/.."

DEBIAN=https://deb.debian.org/debian/pool/main/f/fuse3
WINFSP=https://github.com/winfsp/winfsp/releases/download/v2.2

# dest | url | sha256
FILES="
linux/amd64/bullseye/fuse3_3.10.3-2_amd64.deb|$DEBIAN/fuse3_3.10.3-2_amd64.deb|66b2f3591f55601ff623cb9c4cacad0bad86c81f885a443bb098dd1d4c5764bd
linux/amd64/bullseye/libfuse3-3_3.10.3-2_amd64.deb|$DEBIAN/libfuse3-3_3.10.3-2_amd64.deb|367b9f59f1a4c7993ffad858b23576a44ff9e1a3a31352c492ee53db73087aae
linux/amd64/bookworm/fuse3_3.14.0-4_amd64.deb|$DEBIAN/fuse3_3.14.0-4_amd64.deb|63b97d9b9acf9e8346ba59e87aa36a47205f05050808f8e9087dca603fd07ab8
linux/amd64/bookworm/libfuse3-3_3.14.0-4_amd64.deb|$DEBIAN/libfuse3-3_3.14.0-4_amd64.deb|bf535cec5e965823fd03199b4029f9e9f3952111eb12824b5d2b96c8cca1a918
linux/amd64/trixie/fuse3_3.17.2-3_amd64.deb|$DEBIAN/fuse3_3.17.2-3_amd64.deb|4866550a235224b538a66fcaf95c8a796b6968d21c6f231086e142350b302eea
linux/amd64/trixie/libfuse3-4_3.17.2-3_amd64.deb|$DEBIAN/libfuse3-4_3.17.2-3_amd64.deb|92e2d521ff872755a13aa69dba7b24025a7dc0f0f5aa708c9a86cd3565f570da
linux/arm64/bullseye/fuse3_3.10.3-2_arm64.deb|$DEBIAN/fuse3_3.10.3-2_arm64.deb|05e078130966e555eb0477dc591f70ca1e6302e17ff3d632e992428f5f6acba0
linux/arm64/bullseye/libfuse3-3_3.10.3-2_arm64.deb|$DEBIAN/libfuse3-3_3.10.3-2_arm64.deb|2bbb668f39a5f1d5dfab87b4b17e8b32209e909b08e875fa778de9e9be16ec3d
linux/arm64/bookworm/fuse3_3.14.0-4_arm64.deb|$DEBIAN/fuse3_3.14.0-4_arm64.deb|e44043cf888e2a92adc995b437aacba63c81742b01bbbf551e7e28aa3a5e6e5d
linux/arm64/bookworm/libfuse3-3_3.14.0-4_arm64.deb|$DEBIAN/libfuse3-3_3.14.0-4_arm64.deb|6928a77e354bf66ddae04f070c5e5bd6f3d177b9189fc91d0b15e35500dd1dba
linux/arm64/trixie/fuse3_3.17.2-3_arm64.deb|$DEBIAN/fuse3_3.17.2-3_arm64.deb|713b5cb7d1a035a14d8267446796f4de02805381d657c2130cad25769b86894e
linux/arm64/trixie/libfuse3-4_3.17.2-3_arm64.deb|$DEBIAN/libfuse3-4_3.17.2-3_arm64.deb|66793b6b9a559e95a5ff853cbbff337076ef900c4b0d927f57fd986b3b1bea09
windows/amd64/winfsp-2.2.26323.msi|$WINFSP/winfsp-2.2.26323.msi|36ce01f9eedbbe6842b7fb4bedc79d7d4f71983e8aceb6877b46a07b331c7e19
"

for line in $FILES; do
  IFS='|' read -r dest url sum <<<"$line"
  out="deps/$dest"
  if [[ -f "$out" ]] && echo "$sum  $out" | sha256sum -c --quiet - 2>/dev/null; then
    continue
  fi
  mkdir -p "$(dirname "$out")"
  echo "downloading $dest"
  curl -fsSL --retry 3 -o "$out.part" "$url"
  if ! echo "$sum  $out.part" | sha256sum -c --quiet -; then
    rm -f "$out.part"
    echo "checksum mismatch for $dest" >&2
    exit 1
  fi
  mv "$out.part" "$out"
done
echo "dependencies ready in deps/"
