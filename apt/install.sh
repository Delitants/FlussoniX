#!/bin/sh
set -eu

EXPECTED_FINGERPRINT=8EF4A06B60F9B89C39D1F4386570D33916751290
REPOSITORY_URL=https://delitants.github.io/FlussoniX/apt
ROOT_PREFIX=''
PATH=/usr/sbin:/usr/bin:/sbin:/bin
export PATH

fail() {
  printf 'FlussoniX installation failed: %s\n' "$1" >&2
  exit 1
}

if [ "$(id -u)" -ne 0 ]; then
  fail 'run this installer as root (for example: curl ... | sudo bash)'
fi

os_release="${ROOT_PREFIX}/etc/os-release"
[ -f "$os_release" ] || fail 'OS release information is unavailable'
ID=
VERSION_ID=
# This file is package-manager owned on the supported host.
. "$os_release"
case "${ID:-}:${VERSION_ID:-}" in
  ubuntu:22.04) suite=jammy ;;
  ubuntu:24.04) suite=noble ;;
  ubuntu:26.04) suite=resolute ;;
  debian:12) suite=bookworm ;;
  debian:13) suite=trixie ;;
  *) fail 'supported releases are Debian 12 or 13 and Ubuntu 22.04, 24.04 or 26.04' ;;
esac

architecture=$(dpkg --print-architecture)
case "$architecture" in
  amd64|arm64) ;;
  *) fail 'supported architectures are amd64 and arm64' ;;
esac

case "$REPOSITORY_URL" in
  https://*) ;;
  *) fail 'the repository URL must use HTTPS' ;;
esac

command -v curl >/dev/null 2>&1 || fail 'curl is required to run this installer'

certificate_bundle="${ROOT_PREFIX}/etc/ssl/certs/ca-certificates.crt"
if [ ! -r "$certificate_bundle" ] || ! command -v gpg >/dev/null 2>&1; then
  apt-get update
  DEBIAN_FRONTEND=noninteractive apt-get install -y ca-certificates gnupg
fi
command -v gpg >/dev/null 2>&1 || fail 'GnuPG installation did not provide gpg'
[ -r "$certificate_bundle" ] || fail 'the CA certificate bundle is unavailable'

umask 077
temporary=$(mktemp -d "${TMPDIR:-/tmp}/flussonix-install.XXXXXX") ||
  fail 'cannot create a private temporary directory'
cleanup() {
  rm -rf -- "$temporary"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

downloaded_key="$temporary/archive-key"
curl --fail --silent --show-error --location --proto '=https' --tlsv1.2 \
  --output "$downloaded_key" "${REPOSITORY_URL}/flussonix-archive-keyring.gpg"

# A fresh install may have no root GnuPG home.
mkdir -m 0700 "$temporary/gnupg"
key_listing="$temporary/key-listing"
gpg --homedir "$temporary/gnupg" --batch --no-options --show-keys --with-colons --fingerprint \
  "$downloaded_key" >"$key_listing" 2>/dev/null || fail 'repository key is invalid'
public_key_count=$(awk -F: '$1 == "pub" { count++ } END { print count + 0 }' "$key_listing")
secret_key_count=$(awk -F: '$1 == "sec" { count++ } END { print count + 0 }' "$key_listing")
actual_fingerprint=$(awk -F: '$1 == "fpr" { print toupper($10); exit }' "$key_listing")
[ "$public_key_count" -eq 1 ] && [ "$secret_key_count" -eq 0 ] &&
  [ "$actual_fingerprint" = "$EXPECTED_FINGERPRINT" ] ||
  fail 'repository key fingerprint does not match the pinned key'

dearmored_key="$temporary/flussonix-archive-keyring.gpg"
gpg --homedir "$temporary/gnupg" --batch --yes --no-options --dearmor --output "$dearmored_key" \
  "$downloaded_key" || fail 'repository key cannot be converted to a keyring'

source_file="$temporary/flussonix.sources"
cat >"$source_file" <<EOF
Types: deb
URIs: ${REPOSITORY_URL}
Suites: ${suite}
Components: main
Architectures: ${architecture}
Signed-By: /usr/share/keyrings/flussonix-archive-keyring.gpg
EOF

keyring_directory="${ROOT_PREFIX}/usr/share/keyrings"
sources_directory="${ROOT_PREFIX}/etc/apt/sources.list.d"
keyring="${keyring_directory}/flussonix-archive-keyring.gpg"
source="${sources_directory}/flussonix.sources"
install -d -m 0755 "$keyring_directory"
install -d -m 0755 "$sources_directory"
install -m 0644 "$dearmored_key" "${keyring}.new.$$"
install -m 0644 "$source_file" "${source}.new.$$"
mv -f -- "${keyring}.new.$$" "$keyring"
mv -f -- "${source}.new.$$" "$source"

apt-get update
DEBIAN_FRONTEND=noninteractive apt-get install -y flussonix

credentials="${ROOT_PREFIX}/etc/flussonix/credentials.env"
flussonix="${ROOT_PREFIX}/usr/bin/flussonix"
if [ -e "$credentials" ]; then
  printf '%s\n' 'FlussoniX is already initialized; existing configuration was preserved.'
elif tty >/dev/null 2>&1 </dev/tty; then
  [ -x "$flussonix" ] || fail 'the installed flussonix executable is unavailable'
  "$flussonix" --init </dev/tty >/dev/tty 2>/dev/tty
else
  printf '%s\n' 'FlussoniX is installed. Complete setup with: sudo flussonix --init'
fi
