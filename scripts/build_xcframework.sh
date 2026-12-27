#!/usr/bin/env bash
# Build LatticeDBCore.xcframework for Swift Package Manager (latticedb-swift).
#
# Usage:
#   ./scripts/build_xcframework.sh [--macos-only] [--optimize ReleaseFast|ReleaseSafe|ReleaseSmall] [--out-dir <path>]
#
# Outputs:
#   <out-dir>/LatticeDBCore.xcframework
#   <out-dir>/macos-universal/lib/liblattice.a

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OPTIMIZE="ReleaseFast"
MACOS_ONLY=0
OUT_DIR="${REPO_ROOT}/zig-out/xcframework"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --macos-only)
      MACOS_ONLY=1
      shift
      ;;
    --optimize)
      OPTIMIZE="$2"
      shift 2
      ;;
    --out-dir)
      OUT_DIR="$2"
      shift 2
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 1
      ;;
  esac
done

WORK_DIR="${OUT_DIR}/.build-slices"
rm -rf "${WORK_DIR}" "${OUT_DIR}/LatticeDBCore.xcframework"
mkdir -p "${WORK_DIR}" "${OUT_DIR}"

stage_headers() {
  local dest="$1"
  mkdir -p "${dest}"
  cp "${REPO_ROOT}/include/lattice.h" "${dest}/lattice.h"
  cat > "${dest}/module.modulemap" <<'EOF'
module CLattice [system] {
    header "lattice.h"
    export *
}
EOF
}

# Repack a Zig-produced static archive with Apple's BSD `ar` + `ranlib` so
# every 64-bit Mach-O `.o` member is 8-byte aligned for Xcode 16+ `ld_prime`.
align_static_archive() {
  local archive="$1"
  local tmp_extract
  tmp_extract="$(mktemp -d "${WORK_DIR}/ar_align.XXXXXX")"
  (
    cd "${tmp_extract}"
    /usr/bin/ar -x "${archive}"
    chmod u+rw ./*.o
    rm -f "${archive}"
    /usr/bin/ar -rcs "${archive}" ./*.o
    /usr/bin/ranlib "${archive}"
  )
  rm -rf "${tmp_extract}"
}

echo "==> Building macOS arm64 static library (${OPTIMIZE})..."
(cd "${REPO_ROOT}" && zig build lib -Dtarget=aarch64-macos.13.0 -Doptimize="${OPTIMIZE}" --prefix "${WORK_DIR}/macos-arm64")

echo "==> Building macOS x86_64 static library (${OPTIMIZE})..."
(cd "${REPO_ROOT}" && zig build lib -Dtarget=x86_64-macos.13.0 -Doptimize="${OPTIMIZE}" --prefix "${WORK_DIR}/macos-x86_64")

MACOS_UNIVERSAL="${OUT_DIR}/macos-universal"
mkdir -p "${MACOS_UNIVERSAL}/lib"
align_static_archive "${WORK_DIR}/macos-arm64/lib/liblattice.a"
align_static_archive "${WORK_DIR}/macos-x86_64/lib/liblattice.a"
lipo -create \
  "${WORK_DIR}/macos-arm64/lib/liblattice.a" \
  "${WORK_DIR}/macos-x86_64/lib/liblattice.a" \
  -output "${MACOS_UNIVERSAL}/lib/liblattice.a"
stage_headers "${MACOS_UNIVERSAL}/include"

XCFRAMEWORK_ARGS=(
  -library "${MACOS_UNIVERSAL}/lib/liblattice.a"
  -headers "${MACOS_UNIVERSAL}/include"
)

if [[ "${MACOS_ONLY}" -eq 0 ]] && xcrun --sdk iphoneos --show-sdk-path >/dev/null 2>&1; then
  echo "==> Building iOS arm64 & iOS Simulator static libraries (${OPTIMIZE})..."
  if (cd "${REPO_ROOT}" && zig build lib -Dtarget=aarch64-ios.16.0 -Doptimize="${OPTIMIZE}" --prefix "${WORK_DIR}/ios-arm64") && \
     (cd "${REPO_ROOT}" && zig build lib -Dtarget=aarch64-ios.16.0-simulator -Doptimize="${OPTIMIZE}" --prefix "${WORK_DIR}/iossim-arm64") && \
     (cd "${REPO_ROOT}" && zig build lib -Dtarget=x86_64-ios.16.0-simulator -Doptimize="${OPTIMIZE}" --prefix "${WORK_DIR}/iossim-x86_64"); then
    align_static_archive "${WORK_DIR}/ios-arm64/lib/liblattice.a"
    align_static_archive "${WORK_DIR}/iossim-arm64/lib/liblattice.a"
    align_static_archive "${WORK_DIR}/iossim-x86_64/lib/liblattice.a"
    stage_headers "${WORK_DIR}/ios-arm64/include"
    IOSSIM_UNIVERSAL="${WORK_DIR}/iossim-universal"
    mkdir -p "${IOSSIM_UNIVERSAL}/lib"
    lipo -create \
      "${WORK_DIR}/iossim-arm64/lib/liblattice.a" \
      "${WORK_DIR}/iossim-x86_64/lib/liblattice.a" \
      -output "${IOSSIM_UNIVERSAL}/lib/liblattice.a"
    stage_headers "${IOSSIM_UNIVERSAL}/include"

    XCFRAMEWORK_ARGS+=(
      -library "${WORK_DIR}/ios-arm64/lib/liblattice.a"
      -headers "${WORK_DIR}/ios-arm64/include"
      -library "${IOSSIM_UNIVERSAL}/lib/liblattice.a"
      -headers "${IOSSIM_UNIVERSAL}/include"
    )
  else
    echo "Warning: iOS cross-compile skipped; packaging macOS universal slice only." >&2
  fi
fi

if xcodebuild -version >/dev/null 2>&1; then
  echo "==> Packaging LatticeDBCore.xcframework via xcodebuild..."
  xcodebuild -create-xcframework \
    "${XCFRAMEWORK_ARGS[@]}" \
    -output "${OUT_DIR}/LatticeDBCore.xcframework"
else
  echo "==> Full Xcode not active (CommandLineTools detected); assembling macOS XCFramework bundle layout..."
  XCF="${OUT_DIR}/LatticeDBCore.xcframework"
  SLICE="${XCF}/macos-arm64_x86_64"
  mkdir -p "${SLICE}/Headers"
  cp "${MACOS_UNIVERSAL}/lib/liblattice.a" "${SLICE}/liblattice.a"
  cp "${MACOS_UNIVERSAL}/include/lattice.h" "${SLICE}/Headers/lattice.h"
  cp "${MACOS_UNIVERSAL}/include/module.modulemap" "${SLICE}/Headers/module.modulemap"
  cat > "${XCF}/Info.plist" <<'EOF'
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>AvailableLibraries</key>
	<array>
		<dict>
			<key>BinaryPath</key>
			<string>liblattice.a</string>
			<key>HeadersPath</key>
			<string>Headers</string>
			<key>LibraryIdentifier</key>
			<string>macos-arm64_x86_64</string>
			<key>LibraryPath</key>
			<string>liblattice.a</string>
			<key>SupportedArchitectures</key>
			<array>
				<string>arm64</string>
				<string>x86_64</string>
			</array>
			<key>SupportedPlatform</key>
			<string>macos</string>
		</dict>
	</array>
	<key>CFBundlePackageType</key>
	<string>XFWK</string>
	<key>XCFrameworkFormatVersion</key>
	<string>1.0</string>
</dict>
</plist>
EOF
fi

rm -rf "${WORK_DIR}"
echo "==> Done: ${OUT_DIR}/LatticeDBCore.xcframework"
