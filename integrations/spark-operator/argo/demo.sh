#!/usr/bin/env bash
# Always use a new local cluster, a private kubeconfig and pinned images.
set -euo pipefail
cd "$(dirname "$0")/../../.."
work=$(mktemp -d)
export KUBECONFIG="$work/kubeconfig"
cluster="spark-argo-$(basename "$work" | tr '[:upper:]' '[:lower:]' | tr -cd 'a-z0-9')"
cleanup() {
  result=$?
  if [[ $result != 0 && -s "$KUBECONFIG" ]]; then
    kubectl -n operators get rollouts,leases,pods || true
    kubectl -n jobs get sparkapplications,pods -L canary-candidate || true
    kubectl -n operators logs deployment/gateway --tail=20 --pod-running-timeout=3s || true
    for container in primary secondary webhook; do
      kubectl -n operators logs -l app=spark-operator -c "$container" --prefix --tail=5 || true
    done
    kubectl -n jobs get events --sort-by=.lastTimestamp | tail -10 || true
  fi
  kind delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG"
  rm -rf -- "$work"
}
trap cleanup EXIT
kind create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" \
  --image "${KIND_IMAGE:-kindest/node:v1.34.3}" --wait 120s
[[ $(kubectl config current-context) == "kind-$cluster" ]]
bash hack/install-argo.sh "$cluster" "$work"
docker image inspect spark:4.0.0 >/dev/null 2>&1 || docker pull spark:4.0.0
kind load docker-image --name "$cluster" spark:4.0.0 k8s-canary-router/bridge:dev \
  k8s-canary-router/rollout:2.4.0 k8s-canary-router/rollout:2.5.0
kubectl create namespace operators
kubectl create namespace jobs
kubectl label namespace jobs canary-injection=enabled
kubectl -n jobs create configmap demo-code --from-file=integrations/spark-operator/job.py
# Only the CRDs, service accounts and RBAC come from this release.
helm install primary dist/spark-operator-2.5.0-preview.tgz -n operators \
  -f integrations/spark-operator/primary.yaml --set controller.replicas=0 --set webhook.enable=false --wait
kubectl apply -f integrations/spark-operator/routing-policy.yaml
helm install experiment integrations/spark-operator/argo/chart -n operators
kubectl -n operators rollout status deploy/gateway --timeout=2m
bash integrations/spark-operator/argo/verify.sh "$cluster"
