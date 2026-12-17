#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
ARCH="${1:-arm64}"
MAKE_DMG="${2:-}"
APP_DIR="${ROOT_DIR}/dist/Drift.app"
SLIM_TAGS="$(tr -d '\n' < "${ROOT_DIR}/scripts/slim-tags.txt")"
VERSION_TAG="$("${ROOT_DIR}/scripts/version.sh" tag)"
VERSION_PLAIN="$("${ROOT_DIR}/scripts/version.sh" plain)"
VERSION_COMMIT="$("${ROOT_DIR}/scripts/version.sh" commit)"
LDFLAGS="-s -w -X github.com/drift/drift/internal/version.Version=${VERSION_TAG} -X github.com/drift/drift/internal/version.Commit=${VERSION_COMMIT}"

rm -rf "${APP_DIR}"
mkdir -p "${APP_DIR}/Contents/MacOS" "${APP_DIR}/Contents/Resources"

CGO_ENABLED=0 GOOS=darwin GOARCH="${ARCH}" go build \
  -trimpath \
  -tags="${SLIM_TAGS}" \
  -ldflags="${LDFLAGS}" \
  -o "${APP_DIR}/Contents/MacOS/Drift" \
  "${ROOT_DIR}/cmd/drift-gui"

cp "${ROOT_DIR}/assets/AppIcon.icns" "${APP_DIR}/Contents/Resources/AppIcon.icns"

cat > "${APP_DIR}/Contents/Info.plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>CFBundleDevelopmentRegion</key>
	<string>zh_CN</string>
	<key>CFBundleDisplayName</key>
	<string>Drift</string>
	<key>CFBundleExecutable</key>
	<string>Drift</string>
	<key>CFBundleIconFile</key>
	<string>AppIcon</string>
	<key>CFBundleIdentifier</key>
	<string>com.drift.desktop</string>
	<key>CFBundleInfoDictionaryVersion</key>
	<string>6.0</string>
	<key>CFBundleName</key>
	<string>Drift</string>
	<key>CFBundlePackageType</key>
	<string>APPL</string>
	<key>CFBundleShortVersionString</key>
	<string>${VERSION_PLAIN}</string>
	<key>CFBundleVersion</key>
	<string>${VERSION_PLAIN}</string>
	<key>LSApplicationCategoryType</key>
	<string>public.app-category.utilities</string>
	<key>LSMinimumSystemVersion</key>
	<string>12.0</string>
	<key>NSHighResolutionCapable</key>
	<true/>
	<key>NSLocalNetworkUsageDescription</key>
	<string>Drift 使用局域网发现同一网络下的其他设备并进行高速文件快传。</string>
	<key>NSPrincipalClass</key>
	<string>NSApplication</string>
</dict>
</plist>
PLIST

SIGNED_FIXED=0
IS_APPLE_DEVID=0
if [ -n "${DRIFT_MACOS_PEM_PATH:-}" ]; then
  if ! command -v rcodesign >/dev/null 2>&1; then
    echo "error: DRIFT_MACOS_PEM_PATH is set but rcodesign is not installed" >&2
    exit 1
  fi
  if openssl x509 -in "${DRIFT_MACOS_PEM_PATH}" -noout -subject 2>/dev/null | grep -Fq "Developer ID Application"; then
    IS_APPLE_DEVID=1
    rcodesign sign --pem-file "${DRIFT_MACOS_PEM_PATH}" --code-signature-flags runtime --timestamp-url "http://timestamp.apple.com/ts01" "${APP_DIR}"
  else
    rcodesign sign --pem-file "${DRIFT_MACOS_PEM_PATH}" --timestamp-url none "${APP_DIR}"
  fi
  SIGNED_FIXED=1
elif [ -n "${DRIFT_MACOS_P12_PATH:-}" ] && command -v rcodesign >/dev/null 2>&1; then
  TMP_PEM="$(mktemp)"
  TMP_PASS="$(mktemp)"
  trap 'rm -f "${TMP_PEM}" "${TMP_PASS}"' EXIT
  chmod 600 "${TMP_PEM}" "${TMP_PASS}"
  printf '%s' "${DRIFT_MACOS_P12_PASSWORD:-}" > "${TMP_PASS}"
  if ! openssl pkcs12 -in "${DRIFT_MACOS_P12_PATH}" -nodes -passin "file:${TMP_PASS}" -out "${TMP_PEM}" 2>/dev/null; then
    openssl pkcs12 -legacy -in "${DRIFT_MACOS_P12_PATH}" -nodes -passin "file:${TMP_PASS}" -out "${TMP_PEM}"
  fi
  if openssl x509 -in "${TMP_PEM}" -noout -subject 2>/dev/null | grep -Fq "Developer ID Application"; then
    IS_APPLE_DEVID=1
    rcodesign sign --pem-file "${TMP_PEM}" --code-signature-flags runtime --timestamp-url "http://timestamp.apple.com/ts01" "${APP_DIR}"
  else
    rcodesign sign --pem-file "${TMP_PEM}" --timestamp-url none "${APP_DIR}"
  fi
  rm -f "${TMP_PEM}" "${TMP_PASS}"
  trap - EXIT
  SIGNED_FIXED=1
elif command -v codesign >/dev/null 2>&1; then
  IDENTITY="${DRIFT_MACOS_SIGN_IDENTITY:-}"
  KEYCHAIN_ARGS=()
  if [ -n "${DRIFT_MACOS_KEYCHAIN:-}" ]; then
    KEYCHAIN_ARGS=(--keychain "${DRIFT_MACOS_KEYCHAIN}")
  fi
  if [ -z "${IDENTITY}" ] && command -v security >/dev/null 2>&1; then
    # Prefer Apple Developer ID Application if available, then local fixed Drift certificate.
    DEV_ID_LINE="$(security find-identity -v -p codesigning 2>/dev/null | grep -m 1 'Developer ID Application:' || true)"
    if [ -n "${DEV_ID_LINE}" ]; then
      IDENTITY="$(printf '%s\n' "${DEV_ID_LINE}" | sed -n 's/.*"\(.*\)".*/\1/p')"
      IS_APPLE_DEVID=1
    elif security find-identity -v -p codesigning 2>/dev/null | grep -Fq '"Drift Code Signing"'; then
      IDENTITY="Drift Code Signing"
    fi
  elif [ "${DRIFT_MACOS_IS_DEVID:-0}" = "1" ] || [[ "${IDENTITY}" == *"Developer ID Application"* ]]; then
    IS_APPLE_DEVID=1
  fi
  if [ -n "${IDENTITY}" ]; then
    SIGN_ARGS=(--force --deep "${KEYCHAIN_ARGS[@]}")
    if [ "${IS_APPLE_DEVID}" = "1" ]; then
      SIGN_ARGS+=(--options runtime --timestamp)
    else
      SIGN_ARGS+=(--timestamp=none)
    fi
    codesign "${SIGN_ARGS[@]}" --sign "${IDENTITY}" "${APP_DIR}"
    SIGNED_FIXED=1
  elif [ "${DRIFT_REQUIRE_MACOS_SIGNING:-0}" = "1" ]; then
    echo "error: DRIFT_REQUIRE_MACOS_SIGNING=1 but no fixed macOS signing certificate is configured" >&2
    exit 1
  else
    echo "warning: using ad-hoc signature for ${APP_DIR}; run ./scripts/init-signing-keys.sh for fixed signing" >&2
    codesign --force --deep --sign - "${APP_DIR}"
  fi
elif [ "${DRIFT_REQUIRE_MACOS_SIGNING:-0}" = "1" ]; then
  echo "error: DRIFT_REQUIRE_MACOS_SIGNING=1 but neither rcodesign nor codesign is available" >&2
  exit 1
fi

if command -v codesign >/dev/null 2>&1; then
  codesign --verify --deep --strict --verbose=2 "${APP_DIR}"
fi

if [ "${SIGNED_FIXED}" = "1" ]; then
  if [ "${IS_APPLE_DEVID}" = "1" ]; then
    echo "Signed ${APP_DIR} with Apple Developer ID Application (Hardened Runtime + Timestamp)"
  else
    echo "Signed ${APP_DIR} with fixed certificate"
  fi
fi

# Touch bundle root so Finder immediately refreshes the AppIcon cache.
touch "${APP_DIR}"
echo "Built ${APP_DIR} (darwin/${ARCH}, ${VERSION_TAG})"

if [ "${MAKE_DMG}" = "--dmg" ] && command -v hdiutil >/dev/null 2>&1; then
  DMG_PATH="${ROOT_DIR}/dist/Drift-darwin-${ARCH}.dmg"
  rm -f "${DMG_PATH}"
  # ULFO uses Apple's native LZFSE compression (~60%+ size reduction vs raw .app).
  hdiutil create -volname "Drift" -srcfolder "${APP_DIR}" -ov -format ULFO "${DMG_PATH}" >/dev/null
  if [ "${SIGNED_FIXED}" = "1" ] && command -v codesign >/dev/null 2>&1 && [ -n "${IDENTITY:-}" ]; then
    DMG_SIGN_ARGS=(--force "${KEYCHAIN_ARGS[@]}")
    if [ "${IS_APPLE_DEVID}" = "1" ]; then
      DMG_SIGN_ARGS+=(--timestamp)
    else
      DMG_SIGN_ARGS+=(--timestamp=none)
    fi
    codesign "${DMG_SIGN_ARGS[@]}" --sign "${IDENTITY}" "${DMG_PATH}"
  fi
  echo "Packed ${DMG_PATH}"
fi
