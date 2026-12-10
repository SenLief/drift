#!/usr/bin/env bash
# Resolves the canonical Drift version matching GitHub release tags (e.g. v0.0.3).
# Priority:
#   1. DRIFT_VERSION env var
#   2. Exact git tag on HEAD (e.g. v0.0.3)
#   3. Nearest git tag via git describe (e.g. v0.0.3-1-g75e436f)
#   4. Fallback default from internal/version/version.go
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODE="${1:-tag}" # "tag" (v0.0.3), "plain" (0.0.3), or "commit" (short hash)

resolve_tag() {
  if [ -n "${DRIFT_VERSION:-}" ]; then
    echo "${DRIFT_VERSION}"
    return
  fi
  if command -v git >/dev/null 2>&1 && git -C "${ROOT_DIR}" rev-parse --git-dir >/dev/null 2>&1; then
    local exact
    if exact="$(git -C "${ROOT_DIR}" describe --tags --exact-match 2>/dev/null)" && [ -n "${exact}" ]; then
      echo "${exact}"
      return
    fi
    local desc
    if desc="$(git -C "${ROOT_DIR}" describe --tags --abbrev=7 2>/dev/null)" && [ -n "${desc}" ]; then
      echo "${desc}"
      return
    fi
  fi
  local fallback
  fallback="$(sed -n 's/^var Version = "\([^"]*\)"/\1/p' "${ROOT_DIR}/internal/version/version.go" | head -n 1)"
  echo "${fallback:-v0.0.3}"
}

resolve_commit() {
  if [ -n "${DRIFT_COMMIT:-}" ]; then
    echo "${DRIFT_COMMIT}"
    return
  fi
  if command -v git >/dev/null 2>&1 && git -C "${ROOT_DIR}" rev-parse --git-dir >/dev/null 2>&1; then
    git -C "${ROOT_DIR}" rev-parse --short=7 HEAD 2>/dev/null || true
  fi
}

case "${MODE}" in
  plain)
    tag="$(resolve_tag)"
    echo "${tag#v}"
    ;;
  commit)
    resolve_commit
    ;;
  *)
    tag="$(resolve_tag)"
    case "${tag}" in
      v*|dev) echo "${tag}" ;;
      *) echo "v${tag}" ;;
    esac
    ;;
esac
