#!/bin/bash
# Run natively on an ARM64 Linux CI runner. All media is generated locally.
set -euo pipefail
test "$(uname -m)" = aarch64
package=$(realpath "$1")
test "$(dpkg-deb -f "$package" Architecture)" = arm64
for image in ubuntu:22.04 ubuntu:24.04 ubuntu:26.04 debian:12-slim debian:13-slim; do
  docker run --rm --mount "type=bind,src=$package,dst=/opt/flussonix.deb,readonly"     -e DEBIAN_FRONTEND=noninteractive "$image" bash -ec '
      apt-get -o Acquire::Retries=3 update
      apt-get -o Acquire::Retries=3 install -y --no-install-recommends /opt/flussonix.deb curl
      test "$(dpkg --print-architecture)" = arm64
      . /etc/os-release
      case "$ID:$VERSION_ID" in
        ubuntu:22.04) suite=jammy;; ubuntu:24.04) suite=noble;;
        ubuntu:26.04) suite=resolute;; debian:12) suite=bookworm;; debian:13) suite=trixie;;
        *) exit 1;;
      esac
      grep -Fx "Suites: $suite" /etc/apt/sources.list.d/flussonix.sources
      grep -Fx "Architectures: arm64" /etc/apt/sources.list.d/flussonix.sources
      command -v ffmpeg
      command -v ffprobe
      export FLUSSONIX_ADMIN_PASSWORD=$(head -c24 /dev/urandom | base64)
      export FLUSSONIX_PEER_KEY=$(head -c24 /dev/urandom | base64)
      export FLUSSONIX_SRT_PLAY_PASSPHRASE=$(head -c18 /dev/urandom | base64)
      flussonix --listen 127.0.0.1:18210 --srt-play-listen 127.0.0.1:18211         --srt-play-allow-direct-token --config /run/check.json --media-dir /run/media         --web-dir /usr/share/flussonix/web >/run/server.log 2>&1 &
      daemon=$!
      trap "kill $daemon 2>/dev/null || true; wait $daemon || true" EXIT
      for n in {1..40}; do
        if curl -fs http://127.0.0.1:18210/health >/dev/null;then break;fi
        sleep .25
      done
      kill -0 "$daemon"
      curl --fail-with-body -sS -u "admin:$FLUSSONIX_ADMIN_PASSWORD" -X PUT \
        -H "Content-Type: application/json" \
        http://127.0.0.1:18210/streamer/api/v3/streams/owned \
        -d "{\"inputs\":[{\"url\":\"testsrc://\"}],\"static\":false}" \
        >/run/config-response || { cat /run/config-response; exit 1; }
      timeout -k 2 45 ffmpeg -nostdin -hide_banner -loglevel error -threads 1         -passphrase "$FLUSSONIX_SRT_PLAY_PASSPHRASE"         -i "srt://127.0.0.1:18211?mode=caller&latency=120000&streamid=#!::r=owned,m=request,u=local"         -map 0:v:0 -frames:v 8 -f framemd5 /run/proof
      test "$(grep -c "^0," /run/proof)" = 8
      echo "$ID $VERSION_ID arm64 installation and encrypted SRT passed"
    '
done
