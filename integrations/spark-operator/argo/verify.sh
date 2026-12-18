#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
cluster=${1:?Use make spark-argo-demo}
[[ $cluster == spark-argo-* && -n ${KUBECONFIG:-} && $(kubectl config current-context) == "kind-$cluster" ]]
source ../jobs.sh

ops() { kubectl -n operators "$@"; }
gateway_logs() { ops logs deployment/gateway; }
phase() { ops wait rollout.argoproj.io/spark --for="jsonpath={.status.phase}=$1" --timeout=120s; }
status_patch() { ops patch rollout.argoproj.io/spark --type=merge --subresource=status -p "$1"; }
holder() { ops get lease "spark-$1" -o jsonpath='{.spec.holderIdentity}' | cut -d_ -f1; }
operator_version() { ops get pod "$1" -o jsonpath='{.spec.containers[?(@.name=="webhook")].image}'; }
check_binary() {
  local pod=$1 slot=$2 version=$3 revision=$4 info container
  for container in "$slot" webhook; do
    info=$(ops exec "$pod" -c "$container" -- /usr/bin/spark-operator version)
    grep -F "Version: v$version-preview" <<<"$info" >/dev/null
    grep -F "$revision" <<<"$info" >/dev/null
    echo "Verified $pod/$container binary v$version from $revision"
  done
}
submit() { sed "s/^  name: sample$/  name: $1/" ../application.yaml | kubectl create -f -; }
probe() { kubectl create --dry-run=server -f ../application.yaml -o jsonpath='{.metadata.labels.canary-candidate}'; }
wait_route() {
  local weight=$1 version=$2 log primary secondary
  for _ in {1..90}; do
    log=$(gateway_logs | grep 'routing stable=' | tail -1 || true)
    primary=$(holder primary 2>/dev/null || true)
    secondary=$(holder secondary 2>/dev/null || true)
    if [[ -n $primary && -n $secondary && $log == *"stable=$primary "* && $log == *"weight=$weight" ]] &&
       [[ $(operator_version "$primary" 2>/dev/null) == "k8s-canary-router/rollout:$version" ]]; then
      if [[ $weight == 50 ]]; then
        [[ $log == *"canary=$secondary "* && $(operator_version "$secondary" 2>/dev/null) == k8s-canary-router/rollout:2.5.0 ]] || { sleep 1; continue; }
      elif [[ $(operator_version "$secondary" 2>/dev/null) != "k8s-canary-router/rollout:$version" ]]; then
        sleep 1; continue
      fi
      if [[ $(probe 2>/dev/null) == false ]]; then echo "$log"; return; fi
    fi
    sleep 1
  done
  echo "Timed out waiting for weight=$weight primary=$version" >&2
  return 1
}
executor() {
  kubectl -n jobs get pods -l "sparkoperator.k8s.io/app-name=$1,spark-role=executor" \
    --field-selector=status.phase=Running -o jsonpath='{.items[*].metadata.name}'
}
# Verify both ends of each admission exchange. The gateway only logs a
# successful response after it validates the returned AdmissionReview UID.
check_admission() {
  local job=$1 target=$2 version=$3 label=$4 events backend pod worker
  events=$(gateway_logs)
  backend=$(ops logs "$target" -c webhook)
  pod=$(driver "$job")
  worker=$(executor "$job")
  [[ -n $worker ]]
  for item in "/mutate name=$job" "/validate name=$job" "/pod name=$pod" "/pod name=$worker"; do
    grep -F "path=$item label=$label pod=$target image=k8s-canary-router/rollout:$version allowed=true dry=false" <<<"$events" >/dev/null
  done
  grep -E '(Defaulting|Mutating) SparkApplication' <<<"$backend" | grep -F "$job" >/dev/null
  grep -F 'Validating SparkApplication create' <<<"$backend" | grep -F "$job" >/dev/null
  for name in "$pod" "$worker"; do
    grep -F "$name" <<<"$backend" >/dev/null
  done
  echo "Verified application mutation, validation, driver and executor webhook: $job -> $version ($target)"
}

phase Healthy
wait_route 0 2.4.0
# One template change upgrades all three containers in the actual operator.
kubectl -n operators patch rollout.argoproj.io/spark --type=json -p='[{"op":"replace","path":"/spec/template/spec/containers/0/image","value":"k8s-canary-router/rollout:2.5.0"},{"op":"replace","path":"/spec/template/spec/containers/1/image","value":"k8s-canary-router/rollout:2.5.0"},{"op":"replace","path":"/spec/template/spec/containers/2/image","value":"k8s-canary-router/rollout:2.5.0"}]'
phase Paused
wait_route 50 2.4.0
stable=$(holder primary)
canary=$(holder secondary)
[[ $stable != "$canary" ]]
check_binary "$stable" primary 2.4.0 1199997006678a6d520c0755a0d543b3c1c47649
check_binary "$canary" secondary 2.5.0 b3cca21e7889986e921de211401db6fea2f650c7
submit stable-job
submit canary-job
wait_for_action stable-job false
wait_for_action canary-job true
check_admission stable-job "$stable" 2.4.0 false
check_admission canary-job "$canary" 2.5.0 true
check_writer "$(ops logs "$stable" -c primary)" stable-job canary-job
check_writer "$(ops logs "$canary" -c secondary)" canary-job stable-job
before=$(identity canary-job)
original_executor=$(executor canary-job)
echo "Before abort: $before"
finish_job stable-job

# The only rollback action is an Argo abort. Observe the automatic lease
# transition and require a reconciliation before touching the running job.
start=$SECONDS
status_patch '{"status":{"abort":true}}'
phase Degraded
wait_route 0 2.4.0
adopter=$(holder secondary)
[[ $adopter != "$canary" ]]
check_binary "$adopter" secondary 2.4.0 1199997006678a6d520c0755a0d543b3c1c47649
for _ in {1..60}; do
  if ops logs "$adopter" -c secondary | grep -F 'Reconciling SparkApplication' | grep -F canary-job | grep -F RUNNING >/dev/null; then break; fi
  sleep 1
done
ops logs "$adopter" -c secondary | grep -F 'Reconciling SparkApplication' | grep -F canary-job | grep -F RUNNING | sed -n '1p'
[[ $(identity canary-job) == "$before" && $(field canary-job .status.applicationState.state) == RUNNING ]]
echo "Automatic takeover observed after $((SECONDS-start))s: $canary -> $adopter"

# Exercise both application UPDATE and a real new executor CREATE after abort.
kubectl -n jobs annotate sparkapplication canary-job verification=rollback
[[ -n $original_executor && $original_executor == canary-job-*-exec-* ]]
kubectl -n jobs delete pod "$original_executor" --wait=false
for _ in {1..90}; do
  replacement=$(executor canary-job)
  if [[ -n $replacement && $replacement != *"$original_executor"* ]]; then break; fi
  sleep 1
done
[[ -n $replacement && $replacement != *"$original_executor"* ]]
events=$(gateway_logs)
for item in "/mutate name=canary-job" "/validate name=canary-job" "/pod name=$replacement"; do
  grep -F "path=$item label=true " <<<"$events" | grep -F 'rollout:2.4.0 allowed=true dry=false' >/dev/null
done
echo "Replacement executor admitted on 2.4.0: $replacement"
finish_job canary-job
after=$(identity canary-job)
echo "After abort:  $after"
[[ $before == "$after" ]]
[[ $(field canary-job .metadata.labels.canary-candidate) == true ]]

# Re-enter the same pause, promote, and probe live admission during handoff.
status_patch '{"status":{"abort":false}}'
phase Paused
wait_route 50 2.4.0
status_patch '{"status":{"pauseConditions":null}}'
failures=0
for _ in {1..18}; do
  if [[ $(probe) != false ]]; then failures=$((failures+1)); fi
  sleep 1
done
echo "Promotion dry-run admission failures: $failures / 18"
[[ $failures == 0 ]]
phase Healthy
wait_route 0 2.5.0
promoted=$(holder primary)
check_binary "$promoted" primary 2.5.0 b3cca21e7889986e921de211401db6fea2f650c7
submit promoted-job
wait_for_action promoted-job false
check_admission promoted-job "$promoted" 2.5.0 false
[[ $(ops logs "$promoted" -c primary | grep -F 'Submitting SparkApplication' | grep -Fc promoted-job) == 1 ]]
finish_job promoted-job
kubectl -n jobs get sparkapplications -L canary-candidate
echo "PASS: two versions, versioned webhooks, automatic rollback takeover and promotion."
