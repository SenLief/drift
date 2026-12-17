#!/usr/bin/env bash
# One-time generator for Drift's fixed release signing credentials:
#   1. Android Release Keystore (PKCS12 .jks)
#   2. macOS Code Signing Certificate (.p12)
#   3. Windows Authenticode Certificate (.pfx)
#
# All private keys are stored OUTSIDE the git repository (default: ~/.config/drift-signing).
# Re-running this script is safe: existing keys are never overwritten unless --force is passed.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SIGN_DIR="${DRIFT_SIGNING_DIR:-$HOME/.config/drift-signing}"
FORCE=0
if [ "${1:-}" = "--force" ]; then
  FORCE=1
fi

if [ -z "${JAVA_HOME:-}" ]; then
  if [ -d "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home" ]; then
    export JAVA_HOME="/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
  elif [ -d "/Applications/Android Studio.app/Contents/jbr/Contents/Home" ]; then
    export JAVA_HOME="/Applications/Android Studio.app/Contents/jbr/Contents/Home"
  fi
fi
export PATH="${JAVA_HOME:+$JAVA_HOME/bin:}$PATH"

for bin in openssl base64; do
  if ! command -v "$bin" >/dev/null 2>&1; then
    echo "error: required tool '$bin' not found in PATH" >&2
    exit 1
  fi
done

HAS_KEYTOOL=0
if command -v keytool >/dev/null 2>&1 && keytool -help >/dev/null 2>&1; then
  HAS_KEYTOOL=1
fi

mkdir -p "${SIGN_DIR}"
chmod 700 "${SIGN_DIR}"

SECRETS_ENV="${SIGN_DIR}/secrets.env"
if [ -f "${SECRETS_ENV}" ] && [ "${FORCE}" != "1" ]; then
  # shellcheck disable=SC1090
  source "${SECRETS_ENV}"
fi

gen_pass() {
  openssl rand -hex 18
}

ANDROID_KEYSTORE="${SIGN_DIR}/drift-release.jks"
ANDROID_KEY_ALIAS="${ANDROID_KEY_ALIAS:-drift}"
ANDROID_KEYSTORE_PASSWORD="${ANDROID_KEYSTORE_PASSWORD:-$(gen_pass)}"
ANDROID_KEY_PASSWORD="${ANDROID_KEY_PASSWORD:-${ANDROID_KEYSTORE_PASSWORD}}"

MACOS_P12="${SIGN_DIR}/drift-macos.p12"
MACOS_CERT_PASSWORD="${MACOS_CERT_PASSWORD:-$(gen_pass)}"

WINDOWS_PFX="${SIGN_DIR}/drift-windows.pfx"
WINDOWS_CERT_PASSWORD="${WINDOWS_CERT_PASSWORD:-$(gen_pass)}"

# 1. Android PKCS12 Keystore (valid 10000 days ~27 years)
if [ ! -f "${ANDROID_KEYSTORE}" ] || [ "${FORCE}" = "1" ]; then
  rm -f "${ANDROID_KEYSTORE}"
  if [ "${HAS_KEYTOOL}" = "1" ]; then
    if ! OUT="$(keytool -genkeypair -v \
      -storetype PKCS12 \
      -keystore "${ANDROID_KEYSTORE}" \
      -alias "${ANDROID_KEY_ALIAS}" \
      -keyalg RSA -keysize 4096 \
      -validity 10000 \
      -storepass "${ANDROID_KEYSTORE_PASSWORD}" \
      -keypass "${ANDROID_KEY_PASSWORD}" \
      -dname "CN=Drift, OU=Mobile, O=Drift, C=CN" 2>&1)"; then
      echo "error: keytool failed to generate Android keystore:" >&2
      printf '%s\n' "${OUT}" >&2
      exit 1
    fi
    chmod 600 "${ANDROID_KEYSTORE}"
    echo "[OK] Generated Android keystore (via keytool): ${ANDROID_KEYSTORE}"
  else
    tmp_dir="$(mktemp -d)"
    chmod 700 "${tmp_dir}"
    if ! OUT="$(openssl req -x509 -newkey rsa:4096 -nodes \
      -keyout "${tmp_dir}/key.pem" \
      -out "${tmp_dir}/cert.pem" \
      -days 10000 \
      -sha256 \
      -subj "/CN=Drift/OU=Mobile/O=Drift/C=CN" 2>&1)"; then
      rm -rf "${tmp_dir}"
      echo "error: openssl req failed for Android keystore:" >&2
      printf '%s\n' "${OUT}" >&2
      exit 1
    fi
    if ! OUT="$(openssl pkcs12 -export \
      -inkey "${tmp_dir}/key.pem" \
      -in "${tmp_dir}/cert.pem" \
      -name "${ANDROID_KEY_ALIAS}" \
      -passout "pass:${ANDROID_KEYSTORE_PASSWORD}" \
      -out "${ANDROID_KEYSTORE}" 2>&1)"; then
      rm -rf "${tmp_dir}"
      echo "error: openssl pkcs12 failed for Android keystore:" >&2
      printf '%s\n' "${OUT}" >&2
      exit 1
    fi
    rm -rf "${tmp_dir}"
    chmod 600 "${ANDROID_KEYSTORE}"
    echo "[OK] Generated Android keystore (via openssl, no JDK installed): ${ANDROID_KEYSTORE}"
  fi
else
  echo "[SKIP] Android keystore already exists: ${ANDROID_KEYSTORE}"
fi

generate_code_sign_p12() {
  local out_file="$1"
  local pass="$2"
  local cn="$3"
  local friendly="$4"

  local tmp_dir
  tmp_dir="$(mktemp -d)"
  chmod 700 "${tmp_dir}"

  cat > "${tmp_dir}/ext.cnf" <<EOF
[req]
distinguished_name = dn
x509_extensions = v3_codesign
prompt = no

[dn]
CN = ${cn}
O = Drift
C = CN

[v3_codesign]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature
extendedKeyUsage = critical,codeSigning
subjectKeyIdentifier = hash
EOF

  if ! OUT="$(openssl req -x509 -newkey rsa:4096 -nodes \
    -keyout "${tmp_dir}/key.pem" \
    -out "${tmp_dir}/cert.pem" \
    -days 7300 \
    -sha256 \
    -config "${tmp_dir}/ext.cnf" 2>&1)"; then
    rm -rf "${tmp_dir}"
    echo "error: openssl req failed for ${cn}:" >&2
    printf '%s\n' "${OUT}" >&2
    exit 1
  fi

  # Export PKCS#12 using native LibreSSL on macOS (or OpenSSL -legacy fallback) so macOS Keychain
  # `security import`, rcodesign, and osslsigncode all accept the container without MAC errors.
  local pkcs12_bin="openssl"
  local extra_flags=()
  if [ "$(uname -s)" = "Darwin" ] && [ -x "/usr/bin/openssl" ]; then
    pkcs12_bin="/usr/bin/openssl"
  elif openssl pkcs12 -help 2>&1 | grep -q -- "-legacy"; then
    extra_flags=(-legacy)
  fi
  if ! OUT="$("${pkcs12_bin}" pkcs12 -export "${extra_flags[@]}" \
    -inkey "${tmp_dir}/key.pem" \
    -in "${tmp_dir}/cert.pem" \
    -name "${friendly}" \
    -passout "pass:${pass}" \
    -out "${out_file}" 2>&1)"; then
    rm -rf "${tmp_dir}"
    echo "error: openssl pkcs12 failed for ${cn}:" >&2
    printf '%s\n' "${OUT}" >&2
    exit 1
  fi
  chmod 600 "${out_file}"
  rm -rf "${tmp_dir}"
}

# 2. macOS Code Signing Certificate (.p12, valid 20 years)
if [ ! -f "${MACOS_P12}" ] || [ "${FORCE}" = "1" ]; then
  rm -f "${MACOS_P12}"
  generate_code_sign_p12 "${MACOS_P12}" "${MACOS_CERT_PASSWORD}" "Drift Code Signing" "Drift Code Signing"
  echo "[OK] Generated macOS signing cert: ${MACOS_P12}"
else
  echo "[SKIP] macOS signing cert already exists: ${MACOS_P12}"
fi

# 3. Windows Authenticode Certificate (.pfx, valid 20 years)
if [ ! -f "${WINDOWS_PFX}" ] || [ "${FORCE}" = "1" ]; then
  rm -f "${WINDOWS_PFX}"
  generate_code_sign_p12 "${WINDOWS_PFX}" "${WINDOWS_CERT_PASSWORD}" "Drift Code Signing" "Drift Windows Code Signing"
  echo "[OK] Generated Windows signing cert: ${WINDOWS_PFX}"
else
  echo "[SKIP] Windows signing cert already exists: ${WINDOWS_PFX}"
fi

# Persist passwords in ~/.config/drift-signing/secrets.env (chmod 600, outside git repo)
cat > "${SECRETS_ENV}" <<EOF
ANDROID_KEY_ALIAS='${ANDROID_KEY_ALIAS}'
ANDROID_KEYSTORE_PASSWORD='${ANDROID_KEYSTORE_PASSWORD}'
ANDROID_KEY_PASSWORD='${ANDROID_KEY_PASSWORD}'
MACOS_CERT_PASSWORD='${MACOS_CERT_PASSWORD}'
WINDOWS_CERT_PASSWORD='${WINDOWS_CERT_PASSWORD}'
EOF
chmod 600 "${SECRETS_ENV}"

# Write local gitignored mobile/android/keystore.properties so local APK builds share the exact CI signature
ANDROID_PROPS="${ROOT_DIR}/mobile/android/keystore.properties"
if [ "${DRIFT_WRITE_ANDROID_PROPS:-1}" = "1" ] && [ -d "${ROOT_DIR}/mobile/android" ]; then
  cat > "${ANDROID_PROPS}" <<EOF
storeFile=${ANDROID_KEYSTORE}
storePassword=${ANDROID_KEYSTORE_PASSWORD}
keyAlias=${ANDROID_KEY_ALIAS}
keyPassword=${ANDROID_KEY_PASSWORD}
EOF
  chmod 600 "${ANDROID_PROPS}"
  echo "[OK] Updated local ${ANDROID_PROPS} (gitignored)"
fi

# Print fingerprints for verification
echo ""
echo "=== Certificate Fingerprints (SHA-256) ==="
print_p12_fp() {
  local label="$1"
  local file="$2"
  local pass="$3"
  local fp
  if ! fp="$(openssl pkcs12 -in "${file}" -clcerts -nokeys -passin "pass:${pass}" 2>/dev/null | openssl x509 -noout -fingerprint -sha256 2>/dev/null)"; then
    fp="$(openssl pkcs12 -legacy -in "${file}" -clcerts -nokeys -passin "pass:${pass}" 2>/dev/null | openssl x509 -noout -fingerprint -sha256)"
  fi
  echo "${label}: ${fp}"
}
if [ "${HAS_KEYTOOL}" = "1" ]; then
  echo -n "Android: "
  keytool -list -v -keystore "${ANDROID_KEYSTORE}" -storepass "${ANDROID_KEYSTORE_PASSWORD}" -alias "${ANDROID_KEY_ALIAS}" \
    | grep -m 1 'SHA256:' | sed 's/^[[:space:]]*//'
else
  print_p12_fp "Android" "${ANDROID_KEYSTORE}" "${ANDROID_KEYSTORE_PASSWORD}"
fi
print_p12_fp "macOS  " "${MACOS_P12}" "${MACOS_CERT_PASSWORD}"
print_p12_fp "Windows" "${WINDOWS_PFX}" "${WINDOWS_CERT_PASSWORD}"

echo ""
echo "=== Next Step: Upload the 8 Secrets to GitHub Repository Secrets ==="
echo "If you have GitHub CLI (gh auth login), run:"
cat <<EOF

  source "${SECRETS_ENV}"
  base64 < "${ANDROID_KEYSTORE}" | tr -d '\n' | gh secret set ANDROID_KEYSTORE_BASE64
  printf '%s' "\${ANDROID_KEYSTORE_PASSWORD}" | gh secret set ANDROID_KEYSTORE_PASSWORD
  printf '%s' "\${ANDROID_KEY_ALIAS}"         | gh secret set ANDROID_KEY_ALIAS
  printf '%s' "\${ANDROID_KEY_PASSWORD}"      | gh secret set ANDROID_KEY_PASSWORD
  base64 < "${MACOS_P12}" | tr -d '\n'        | gh secret set MACOS_CERT_P12_BASE64
  printf '%s' "\${MACOS_CERT_PASSWORD}"       | gh secret set MACOS_CERT_PASSWORD
  base64 < "${WINDOWS_PFX}" | tr -d '\n'      | gh secret set WINDOWS_CERT_PFX_BASE64
  printf '%s' "\${WINDOWS_CERT_PASSWORD}"     | gh secret set WINDOWS_CERT_PASSWORD

EOF
echo "Optional (macOS local builds share the same fixed signature):"
echo "  security import \"${MACOS_P12}\" -k ~/Library/Keychains/login.keychain-db -P \"\$MACOS_CERT_PASSWORD\" -T /usr/bin/codesign"
echo ""
echo "IMPORTANT: Back up ${SIGN_DIR}/ securely (e.g. password manager). Losing these keys means future upgrades will require reinstall."
