#!/usr/bin/env bash
# Only install into the temporary kind cluster supplied by the demo.
set -euo pipefail
cluster=${1:?Missing cluster}
work=${2:?Missing work directory}
[[ -n ${KUBECONFIG:-} && $(kubectl config current-context) == "kind-$cluster" ]]
version=v1.8.4
kubectl create namespace argo-rollouts --dry-run=client -o yaml | kubectl apply -f -
manifest="$work/argo.yaml"
cached=""
if command -v go >/dev/null; then
  cached="$(go env GOMODCACHE)/github.com/argoproj/argo-rollouts@$version/manifests/install.yaml"
fi
if [[ -f "$cached" ]]; then
  cp "$cached" "$manifest"
  sha=bb5398c2f7a5a9cfa5fe221ebef74bd248dd13aafdaf0fd215e6d93cd917bb5b
elif curl -fsSL --connect-timeout 10 --max-time 40 "https://github.com/argoproj/argo-rollouts/releases/download/$version/install.yaml" -o "$manifest"; then
  sha=ecd45f3382e2786949af92e074da4fc8c1ccec59c86b5c66ecdad470330f2a36
else
  curl -fsSL --retry 2 --max-time 60 "https://raw.githubusercontent.com/argoproj/argo-rollouts/$version/manifests/install.yaml" -o "$manifest"
  sha=bb5398c2f7a5a9cfa5fe221ebef74bd248dd13aafdaf0fd215e6d93cd917bb5b
fi
if command -v sha256sum >/dev/null; then
  echo "$sha  $manifest" | sha256sum -c -
else
  echo "$sha  $manifest" | shasum -a 256 -c -
fi
controller="quay.io/argoproj/argo-rollouts:$version"
docker image inspect "$controller" >/dev/null 2>&1 || docker pull "$controller"
# kind imports all platforms in an archive. A multi-arch index can reference
# layers Docker never pulled, so export just the local controller image.
platform=$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$controller")
archive=$(mktemp "$work/argo-controller.XXXXXX")
trap 'rm -f -- "$archive"' EXIT
if docker image save --platform "$platform" -o "$archive" "$controller"; then
  kind load image-archive --name "$cluster" "$archive"
else
  # Older Docker engines lack platform-specific exports.
  echo "Could not export $platform separately, trying kind's default image loader" >&2
  kind load docker-image --name "$cluster" "$controller"
fi
sed -E "s|image: quay.io/argoproj/argo-rollouts:.*|image: $controller|; s/imagePullPolicy: Always/imagePullPolicy: IfNotPresent/" "$manifest" \
  | kubectl apply --server-side -n argo-rollouts -f - >/dev/null
kubectl -n argo-rollouts rollout status deploy/argo-rollouts --timeout=120s
