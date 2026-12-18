#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
case $(docker info --format '{{.Architecture}}') in
  arm64|aarch64) arch=arm64 ;;
  amd64|x86_64) arch=amd64 ;;
  *) echo "Expected an arm64 or amd64 Docker engine" >&2; exit 1 ;;
esac
CGO_ENABLED=0 GOARCH=$arch GOOS=linux go build -trimpath -buildvcs=false -ldflags="-s -w" -o "$work/bridge" ./cmd
cp Dockerfile "$work"
docker build -t k8s-canary-router/bridge:dev "$work"
for v in 2.4.0 2.5.0; do
  docker build --build-arg "BASE=k8s-canary-router/spark-operator:$v-preview" -t "k8s-canary-router/rollout:$v" "$work"
done
if [[ $(docker image inspect --format '{{.Id}}' k8s-canary-router/rollout:2.4.0) == \
      $(docker image inspect --format '{{.Id}}' k8s-canary-router/rollout:2.5.0) ]]; then
  echo "The two Rollout images are identical" >&2
  exit 1
fi
