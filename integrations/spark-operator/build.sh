#!/usr/bin/env bash
# Materialize only a checksum-verified public tree in a disposable directory.
set -euo pipefail
cd "$(dirname "$0")"
here=$PWD
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
revision=b3cca21e7889986e921de211401db6fea2f650c7
sha=112e0f87c13b711ac4bfbccde845176c8979996126d94e305fba3889730a7872
version=2.5.0
patch="$here/partition.patch"
if [[ ${1:-image} == image24 || ${1:-image} == check24 ]]; then
  version=2.4.0
  revision=1199997006678a6d520c0755a0d543b3c1c47649
  sha=8c32970ed6b4a1d3f60903de9bafa71d7a5e149bf86963bdac684925db255369
  patch="$here/argo/v2.4.0.patch"
fi
archive="$work/source.tar.gz"
curl --retry 3 --max-time 120 -fsSL "https://codeload.github.com/kubeflow/spark-operator/tar.gz/$revision" -o "$archive"
if command -v sha256sum >/dev/null; then
  echo "$sha  $archive" | sha256sum -c -
else
  echo "$sha  $archive" | shasum -a 256 -c -
fi
mkdir "$work/source" "$work/image"
tar -xzf "$archive" --strip-components=1 -C "$work/source"
cd "$work/source"
git apply --check "$patch"
git apply "$patch"
export GOWORK=off
chart=charts/spark-operator-chart
if [[ $version == 2.5.0 ]]; then
  helm lint "$chart" -f "$here/primary.yaml"
  helm lint "$chart" -f "$here/candidate.yaml"
fi
# The upstream Ginkgo suite needs external envtest binaries. All other tests
# in this package, including the selector and stale work tests, run here.
go test -mod=readonly -skip '^TestControllers$' ./internal/controller/sparkapplication
case ${1:-image} in
  check|check24) go build -mod=readonly -buildvcs=false -o "$work/operator" ./cmd/operator; exit 0 ;;
  image|image24|demo) ;;
  *) echo "Usage: $0 [check|check24|image|image24|demo]" >&2; exit 2 ;;
esac
case $(docker info --format '{{.Architecture}}') in
  arm64|aarch64) arch=arm64 ;;
  amd64|x86_64) arch=amd64 ;;
  *) echo "Expected an arm64 or amd64 Docker engine" >&2; exit 1 ;;
esac
# Use each release's own version package. The preview includes a local patch.
if [[ $version == 2.4.0 ]]; then
  pkg=github.com/kubeflow/spark-operator/v2
  version_var=version
else
  pkg=k8s.io/component-base/version
  version_var=gitVersion
fi
flags="-s -w -X $pkg.$version_var=v$version-preview -X $pkg.gitCommit=$revision -X $pkg.gitTreeState=dirty"
CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -mod=readonly -buildvcs=false -trimpath \
  -ldflags="$flags" -o "$work/image/spark-operator" ./cmd/operator
cp LICENSE entrypoint.sh "$here/Dockerfile" "$work/image/"
docker build -t "k8s-canary-router/spark-operator:$version-preview" "$work/image"
# The demo uses a single set of CRDs and permissions from the newer chart.
if [[ $version == 2.4.0 ]]; then exit 0; fi
out="$here/../../dist"
mkdir -p "$out"
helm package "$chart" --version 2.5.0-preview --destination "$out"
if [[ ${1:-image} == demo ]]; then
  bash "$here/demo.sh" "$out/spark-operator-2.5.0-preview.tgz"
fi
