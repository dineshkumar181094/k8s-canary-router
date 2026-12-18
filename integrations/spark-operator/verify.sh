#!/usr/bin/env bash
# Only operate inside the throwaway cluster created by demo.sh.
set -euo pipefail
chart=${1:?Missing chart}
cluster=${2:?Missing kind cluster}
[[ $cluster == spark-demo-* && -n ${KUBECONFIG:-} && $(kubectl config current-context) == "kind-$cluster" ]]
cd "$(dirname "$0")"

source ./jobs.sh
saved_logs() { kubectl -n operators logs "deployment/$1-controller"; }

wait_for_action stable-job false
wait_for_action canary-job true
check_writer "$(saved_logs primary)" stable-job canary-job
check_writer "$(saved_logs candidate)" canary-job stable-job
before=$(identity canary-job)
echo "Canary driver UID / submission ID / attempts before rollback: $before"
finish_job stable-job

# No new canary assignments. Wait for the old writer to exit before widening
# primary's selector. Never try to infer process termination from a missed read.
helm upgrade demo ../../charts/k8s-canary-router -n operators --reuse-values --set weight=0 --wait
kubectl -n operators rollout status deployment/demo-router --timeout=90s
kubectl -n operators scale deployment/candidate-controller --replicas=0
for _ in {1..60}; do
  pods=$(kubectl -n operators get pods -l track=canary -o name)
  [[ -n "$pods" ]] || break
  sleep 1
done
[[ -z "$pods" ]] || { echo "Canary is still present. Stopping before takeover." >&2; exit 1; }
helm upgrade primary "$chart" -n operators --reuse-values --set-string controller.applicationSelector= --wait
kubectl -n operators rollout status deployment/primary-controller --timeout=120s
for _ in {1..60}; do
  if saved_logs primary | grep -F 'Reconciling SparkApplication' | grep -F canary-job >/dev/null; then break; fi
  sleep 1
done
saved_logs primary | grep -F 'Reconciling SparkApplication' | grep -F canary-job | sed -n '1p'
[[ $(identity canary-job) == "$before" ]]
[[ $(field canary-job .status.applicationState.state) == RUNNING ]]
finish_job canary-job
after=$(identity canary-job)
echo "Canary driver UID / submission ID / attempts after rollback:  $after"
[[ "$after" == "$before" ]]
kubectl -n jobs get sparkapplications -L canary-candidate
echo "PASS: stable completed the running canary job with its original driver and one submission."
