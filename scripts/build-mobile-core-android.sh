#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${OUT_DIR:-$ROOT_DIR/dist/mobile}"
OUT_AAR="${OUT_AAR:-$OUT_DIR/driftcore.aar}"
TARGETS="${TARGETS:-android/arm64}"
ANDROID_API="${ANDROID_API:-26}"

# Locate Java 17+ if JAVA_HOME is not set
if [ -z "${JAVA_HOME:-}" ]; then
  if [ -d "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home" ]; then
    export JAVA_HOME="/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
  elif [ -d "/Applications/Android Studio.app/Contents/jbr/Contents/Home" ]; then
    export JAVA_HOME="/Applications/Android Studio.app/Contents/jbr/Contents/Home"
  fi
fi

export ANDROID_HOME="${ANDROID_HOME:-$HOME/Library/Android/sdk}"
export ANDROID_SDK_ROOT="${ANDROID_SDK_ROOT:-$ANDROID_HOME}"

if [ -z "${ANDROID_NDK_HOME:-}" ] && [ -d "$ANDROID_HOME/ndk" ]; then
  LATEST_NDK="$(ls -1 "$ANDROID_HOME/ndk" | sort -V | tail -n 1)"
  if [ -n "$LATEST_NDK" ]; then
    export ANDROID_NDK_HOME="$ANDROID_HOME/ndk/$LATEST_NDK"
  fi
fi

GOPATH_BIN="$(go env GOPATH)/bin"
export PATH="$GOPATH_BIN:${JAVA_HOME:+$JAVA_HOME/bin:}$PATH"

if ! command -v gomobile >/dev/null 2>&1; then
  echo "error: gomobile not found in PATH ($GOPATH_BIN). Run: go install golang.org/x/mobile/cmd/gomobile@latest" >&2
  exit 1
fi
if [ -z "${ANDROID_NDK_HOME:-}" ] || [ ! -d "$ANDROID_NDK_HOME" ]; then
  echo "error: ANDROID_NDK_HOME not found under $ANDROID_HOME/ndk" >&2
  exit 1
fi

SLIM_TAGS="$(tr -d '\n' < "$ROOT_DIR/scripts/slim-tags.txt")"
VERSION_TAG="$("$ROOT_DIR/scripts/version.sh" tag)"
VERSION_COMMIT="$("$ROOT_DIR/scripts/version.sh" commit)"
LDFLAGS="-s -w -X github.com/drift/drift/internal/version.Version=${VERSION_TAG} -X github.com/drift/drift/internal/version.Commit=${VERSION_COMMIT}"

mkdir -p "$(dirname "$OUT_AAR")"
cd "$ROOT_DIR"

echo "Building $OUT_AAR (version=$VERSION_TAG, targets=$TARGETS, androidapi=$ANDROID_API, NDK=$(basename "$ANDROID_NDK_HOME"))..."
gomobile bind \
  -v \
  -target="$TARGETS" \
  -androidapi="$ANDROID_API" \
  -javapkg="com.drift.core" \
  -trimpath \
  -tags="$SLIM_TAGS" \
  -ldflags="$LDFLAGS" \
  -o "$OUT_AAR" \
  ./mobile/core

ls -lh "$OUT_AAR"

ANDROID_LIBS_DIR="$ROOT_DIR/mobile/android/app/libs"
if [ -d "$ROOT_DIR/mobile/android/app" ]; then
  mkdir -p "$ANDROID_LIBS_DIR"
  cp "$OUT_AAR" "$ANDROID_LIBS_DIR/driftcore.aar"
  echo "Synced AAR to $ANDROID_LIBS_DIR/driftcore.aar"
fi
