#!/usr/bin/env bash
# Called by build.sh with the patched public chart in a temporary directory.
set -euo pipefail
chart=${1:?Use make spark-demo}
cd "$(dirname "$0")"
router=../../charts/k8s-canary-router
work=$(mktemp -d)
export KUBECONFIG="$work/kubeconfig"
cluster="spark-demo-$(basename "$work" | tr '[:upper:]' '[:lower:]' | tr -cd 'a-z0-9')"
cleanup() {
  result=$?
  if [[ $result != 0 && -s "$KUBECONFIG" ]]; then
    kubectl get pods -A || true
    kubectl -n jobs get sparkapplications -L canary-candidate || true
    kubectl -n jobs get events --sort-by=.lastTimestamp | tail -15 || true
    for deployment in primary-controller candidate-controller primary-webhook; do
      kubectl -n operators logs "deploy/$deployment" --tail=8 --pod-running-timeout=3s || true
    done
    for driver in stable-job-driver canary-job-driver; do
      kubectl -n jobs logs "$driver" --tail=12 || true
    done
  fi
  kind delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG"
  rm -rf -- "$work"
}
trap cleanup EXIT
kind create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --wait 120s \
  --image "${KIND_IMAGE:-kindest/node:v1.34.3}"
[[ $(kubectl config current-context) == "kind-$cluster" ]]
docker image inspect spark:4.0.0 >/dev/null 2>&1 || docker pull spark:4.0.0
kind load docker-image --name "$cluster" spark:4.0.0 k8s-canary-router/spark-operator:2.5.0-preview k8s-canary-router:dev
kubectl create namespace jobs
kubectl label namespace jobs canary-injection=enabled
kubectl create namespace operators
kubectl -n jobs create configmap demo-code --from-file=job.py
helm install primary "$chart" -n operators -f primary.yaml --wait --timeout 3m
kubectl apply -f routing-policy.yaml
helm install candidate "$chart" -n operators -f candidate.yaml --skip-crds --wait --timeout 3m
helm install demo "$router" -n operators -f router.yaml --wait --timeout 2m

# A server dry run checks both webhooks without consuming an assignment.
for _ in {1..45}; do
  if [[ $(kubectl create --dry-run=server -f application.yaml -o jsonpath='{.metadata.labels.canary-candidate}' 2>/dev/null) == false ]]; then
    break
  fi
  sleep 1
done
[[ $(kubectl create --dry-run=server -f application.yaml -o jsonpath='{.metadata.labels.canary-candidate}') == false ]]
for job in stable-job canary-job; do
  sed "s/^  name: sample$/  name: $job/" application.yaml | kubectl create -f -
done
if error=$(kubectl -n jobs label sparkapplication canary-job canary-candidate=false --overwrite --dry-run=server 2>&1); then
  echo "Expected a mid-flight label change to be denied" >&2
  exit 1
fi
grep -F 'The application routing label is immutable' <<<"$error" >/dev/null
echo "Blocked reassignment of an existing SparkApplication."

# Check the original controller, assignment and identity before handoff.
bash ./verify.sh "$chart" "$cluster"
