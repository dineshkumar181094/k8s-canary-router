# Shared checks for the two disposable Spark demonstrations.
field() {
  kubectl -n jobs get sparkapplication "$1" -o "jsonpath={$2}"
}
driver() { field "$1" .status.driverInfo.podName; }
identity() {
  local job=$1
  kubectl -n jobs get pod "$(driver "$job")" -o jsonpath='{.metadata.uid}'
  printf '/%s/%s' "$(field "$job" .status.submissionID)" "$(field "$job" .status.submissionAttempts)"
}
wait_for_action() {
  local job=$1 expected=$2 pod state
  [[ $(field "$job" .metadata.labels.canary-candidate) == "$expected" ]]
  for _ in {1..120}; do
    state=$(field "$job" .status.applicationState.state)
    case "$state" in
      FAILED|SUBMISSION_FAILED|FAILING) echo "$job entered $state" >&2; return 1 ;;
      RUNNING)
        pod=$(driver "$job")
        if kubectl -n jobs logs "$pod" 2>/dev/null | grep -F 'First action complete' >/dev/null; then
          [[ $(kubectl -n jobs get pod "$pod" -o jsonpath='{.metadata.labels.canary-candidate}') == "$expected" ]]
          [[ $(kubectl -n jobs get pods -l "sparkoperator.k8s.io/app-name=$job,spark-role=executor" -o jsonpath='{.items[*].metadata.labels.canary-candidate}') == "$expected" ]]
          [[ $(field "$job" .status.submissionAttempts) == 1 && -n $(field "$job" .status.submissionID) ]]
          echo "$job: driver and executor agree on canary-candidate=$expected"
          return 0
        fi ;;
    esac
    sleep 2
  done
  echo "$job did not finish its first action" >&2
  return 1
}
check_writer() {
  local log=$1 own=$2 foreign=$3
  [[ $(grep -F 'Submitting SparkApplication' <<<"$log" | grep -Fc "$own" || true) == 1 ]]
  if grep -F 'Reconciling SparkApplication' <<<"$log" | grep -F "$foreign" >/dev/null; then
    echo "Unexpected controller handled $foreign" >&2
    return 1
  fi
}
finish_job() {
  local pod
  pod=$(driver "$1")
  kubectl -n jobs exec "$pod" -- touch /tmp/finish-demo
  kubectl -n jobs wait "sparkapplication/$1" --for=jsonpath='{.status.applicationState.state}'=COMPLETED --timeout=120s
  kubectl -n jobs logs "$pod" | grep -F 'Second action complete, sum=499500'
  [[ $(field "$1" .status.submissionAttempts) == 1 ]]
}
