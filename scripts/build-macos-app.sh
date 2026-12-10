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

if command -v codesign >/dev/null 2>&1; then
  codesign --force --deep --sign - "${APP_DIR}"
fi

# Touch bundle root so Finder immediately refreshes the AppIcon cache.
touch "${APP_DIR}"
echo "Built ${APP_DIR} (darwin/${ARCH}, ${VERSION_TAG})"

if [ "${MAKE_DMG}" = "--dmg" ] && command -v hdiutil >/dev/null 2>&1; then
  DMG_PATH="${ROOT_DIR}/dist/Drift-darwin-${ARCH}.dmg"
  rm -f "${DMG_PATH}"
  # ULFO uses Apple's native LZFSE compression (~60%+ size reduction vs raw .app).
  hdiutil create -volname "Drift" -srcfolder "${APP_DIR}" -ov -format ULFO "${DMG_PATH}" >/dev/null
  echo "Packed ${DMG_PATH}"
fi
