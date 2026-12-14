#!/usr/bin/env bash
# Build once on an x86-64 Docker host. Neither Cloud Shell nor the VM needs Cargo.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
out=${1:-dist/Predict-Google-Cloud.tar.gz}
mkdir -p "$(dirname "$out")"
work=$(mktemp -d)
cid=
cleanup() {
  if [[ -n $cid ]]; then docker container rm "$cid" >/dev/null; fi
  rm -rf -- "$work"
}
trap cleanup EXIT
base="$work/Predict-Google-Cloud"
payload="$work/payload"
mkdir -p "$base" "$payload"
if [[ -n ${PREDICT_GCE_IMAGE:-} ]]; then
  image=$PREDICT_GCE_IMAGE
else
  image=predict-paper-gce:package
  docker build --platform=linux/amd64 -t "$image" .
fi
[[ $(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$image") == linux/amd64 ]] || { echo '需要 linux/amd64 镜像' >&2; exit 1; }
# Reject an exchange-enabled binary even if its default runtime mode is paper.
status=$(docker run --rm --network none --read-only --tmpfs /data:rw,nosuid,noexec,uid=1000,gid=1000,mode=700 \
  --env MODE=paper --env FEED=offline --env TELEGRAM_SEND=no "$image" status)
[[ $status == *'"exchange_compiled": false'* && $status == *'"mode": "paper"'* ]] || { echo '只允许打包未编入交易组件的模拟版' >&2; exit 1; }
cid=$(docker create --network none "$image" replay)
docker cp "$cid:/usr/local/bin/predict-cluster" "$payload/predict-cluster"
# Copy an explicit allowlist. No local data, .env, API secrets, git history or build tree.
for file in config.json markets.json watchlist.json simulation.json fixtures; do
  docker cp "$cid:/app/$file" "$payload/"
done
cp deploy/google-cloud/{install.sh,predictctl,predict-paper.service,bot.env.example} "$payload/"
cp deploy/google-cloud/{google-cloud.sh,README.md} "$base/"
chmod 0755 "$payload"/{predict-cluster,predictctl,install.sh} "$base/google-cloud.sh"
(
  cd "$payload"
  sha256sum bot.env.example config.json install.sh markets.json predict-cluster predict-paper.service \
    predictctl simulation.json watchlist.json fixtures/* > SHA256SUMS
  sha256sum -c SHA256SUMS --quiet
)
tar --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner -C "$payload" -czf "$base/release.tar.gz" .
(cd "$base" && sha256sum release.tar.gz > release.tar.gz.sha256)
tar --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner -C "$work" -czf "$out" Predict-Google-Cloud
sha256sum "$out"
