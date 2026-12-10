#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_TYPE="${1:-release}" # "release" or "debug"
SKIP_CORE="${SKIP_CORE:-0}"

if [ -z "${JAVA_HOME:-}" ]; then
  if [ -d "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home" ]; then
    export JAVA_HOME="/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
  elif [ -d "/Applications/Android Studio.app/Contents/jbr/Contents/Home" ]; then
    export JAVA_HOME="/Applications/Android Studio.app/Contents/jbr/Contents/Home"
  fi
fi

VERSION_TAG="$("$ROOT_DIR/scripts/version.sh" tag)"
VERSION_PLAIN="$("$ROOT_DIR/scripts/version.sh" plain)"
export DRIFT_VERSION="$VERSION_TAG"

if [ "$SKIP_CORE" != "1" ] || [ ! -f "$ROOT_DIR/mobile/android/app/libs/driftcore.aar" ]; then
  bash "$ROOT_DIR/scripts/build-mobile-core-android.sh"
fi

cd "$ROOT_DIR/mobile/android"
if [ "$BUILD_TYPE" = "debug" ]; then
  ./gradlew assembleDebug -PdriftVersion="$VERSION_PLAIN"
  SRC_APK="app/build/outputs/apk/debug/app-debug.apk"
  OUT_APK="$ROOT_DIR/dist/mobile/DriftDrop-android-arm64-debug.apk"
else
  ./gradlew assembleRelease -PdriftVersion="$VERSION_PLAIN"
  SRC_APK="app/build/outputs/apk/release/app-release.apk"
  OUT_APK="$ROOT_DIR/dist/mobile/DriftDrop-android-arm64.apk"
fi

mkdir -p "$(dirname "$OUT_APK")"
cp "$SRC_APK" "$OUT_APK"
echo "Built Android APK ($VERSION_TAG):"
ls -lh "$OUT_APK"
