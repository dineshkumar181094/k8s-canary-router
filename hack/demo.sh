#!/usr/bin/env bash
# This script always uses a disposable kind cluster and a private kubeconfig.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
export KUBECONFIG="$work/kubeconfig"
cluster="canary-router-$(basename "$work" | tr '[:upper:]' '[:lower:]' | tr -cd 'a-z0-9')"
mode=${1:-fixed}
chart=charts/k8s-canary-router
cleanup() {
  result=$?
  if [[ $result != 0 && -s "$KUBECONFIG" ]]; then
    kubectl get pods -A || true
    kubectl -n routing logs deploy/demo-router --tail=20 || true
  fi
  kind delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG"
  rm -rf -- "$work"
}
trap cleanup EXIT
kind create cluster --name "$cluster" --image "${KIND_IMAGE:-kindest/node:v1.34.3}" \
  --kubeconfig "$KUBECONFIG" --wait 120s
[[ $(kubectl config current-context) == "kind-$cluster" ]]
kind load docker-image --name "$cluster" k8s-canary-router:dev
kubectl create namespace jobs
kubectl label namespace jobs canary-injection=enabled
helm install demo "$chart" -n routing --create-namespace --wait --timeout 2m \
  --set image.pullPolicy=Never --set webhook.failurePolicy=Fail --set weight=20
kubectl -n routing rollout status deployment/demo-router --timeout=90s

# Wait for the API server to pick up webhook registration without spending a slot.
ready=false
for _ in {1..30}; do
  if [[ $(kubectl -n jobs create configmap probe --dry-run=server -o jsonpath='{.metadata.labels.canary-candidate}' 2>/dev/null) == false ]]; then
    ready=true
    break
  fi
  sleep 1
done
[[ $ready == true ]] || { echo "The webhook did not become ready" >&2; exit 1; }

batch() {
  local prefix=$1 expected=$2 count=0 label
  for i in {1..10}; do
    label=$(kubectl -n jobs create configmap "$prefix-$i" -o jsonpath='{.metadata.labels.canary-candidate}')
    case "$label" in
      true) count=$((count+1)) ;;
      false) ;;
      *) echo "Unexpected label on $prefix-$i: $label" >&2; exit 1 ;;
    esac
  done
  printf '%s: %d canary, %d stable\n' "$prefix" "$count" "$((10-count))"
  [[ $count == "$expected" ]]
}
batch fixed 2
kubectl -n jobs get configmaps -L canary-candidate
[[ -z $(kubectl -n default create configmap outside -o jsonpath='{.metadata.labels.canary-candidate}') ]]
[[ $(kubectl -n jobs create -f - -o jsonpath='{.metadata.labels.canary-candidate}' <<'YAML'
apiVersion: v1
kind: ConfigMap
metadata:
  name: override
  labels:
    canary-candidate: "true"
YAML
) == true ]]
echo "Namespace exclusion, dry run and explicit override passed."
if [[ $mode != argo ]]; then exit 0; fi

bash hack/install-argo.sh "$cluster" "$work"
kubectl -n default apply -f examples/rollout.yaml
kubectl wait -n default --for=jsonpath='{.status.phase}'=Healthy rollout.argoproj.io/sample --timeout=120s
cert_before=$(kubectl -n routing get secret demo-router-tls -o jsonpath='{.data.ca\.crt}')
helm upgrade demo "$chart" -n routing --wait --timeout 2m --reuse-values \
  --set provider=argo --set argo.namespace=default --set argo.name=sample --set argo.pollInterval=1s
[[ $(kubectl -n routing get secret demo-router-tls -o jsonpath='{.data.ca\.crt}') == "$cert_before" ]]
kubectl -n routing rollout status deployment/demo-router --timeout=90s
kubectl -n default patch rollout.argoproj.io/sample --type merge \
  -p '{"spec":{"template":{"metadata":{"annotations":{"demo-revision":"2"}}}}}'
kubectl wait -n default --for=jsonpath='{.status.phase}'=Paused rollout.argoproj.io/sample --timeout=120s
wait_for_weight() {
  for _ in {1..40}; do
    if kubectl -n routing logs deploy/demo-router -c router | grep 'Rollout weight refreshed' | tail -1 | grep -q "percent=$1$"; then return; fi
    sleep 1
  done
  echo "Timed out waiting for weight $1" >&2
  return 1
}
wait_for_weight 50
batch paused 5
kubectl -n default patch rollout.argoproj.io/sample --subresource=status --type merge -p '{"status":{"abort":true}}'
wait_for_weight 0
batch aborted 0
echo "Argo Rollouts pause, abort and certificate reuse passed."
