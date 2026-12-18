# Inspect a Spark Operator rollout in kind

[Back to the implementation guide](spark-operator-canary.md) · [Troubleshooting](#troubleshooting)

Use this lab to inspect the cluster before and after the rollback test. It repeats the installation from [demo.sh](../integrations/spark-operator/argo/demo.sh) and runs the same [verification script](../integrations/spark-operator/argo/verify.sh). For an unattended run, use `make spark-argo-demo` instead. **Choose one path per cluster.**

## 1. Build the images

Check the [prerequisites](spark-operator-canary.md#prerequisites) first. Run each block in order from the repository root. These commands use local Docker tags. They do not publish images.

```bash
make spark-argo-images
docker image inspect --format '{{.Id}}' \
  k8s-canary-router/rollout:2.4.0 k8s-canary-router/rollout:2.5.0
```

Expect two different IDs. The build also produces `dist/spark-operator-2.5.0-preview.tgz`. You can repeat the lab from step 2 without rebuilding until you change the code or remove the images.

## 2. Start an isolated shell and cluster

Open a disposable Bash shell in the same directory. Run this line by itself.

```sh
bash --noprofile --norc
```

Paste the remaining blocks into **that shell**. The exit trap deletes only the cluster created here and its temporary files. A failed command exits this shell. If you stop early, run `exit` before continuing in your usual shell.

```bash
set -euo pipefail
lab=$(mktemp -d)
cluster="spark-argo-$(basename "$lab" | tr '[:upper:]' '[:lower:]' | tr -cd 'a-z0-9')"
export KUBECONFIG="$lab/kubeconfig"
spark_dir=integrations/spark-operator
readonly lab cluster KUBECONFIG spark_dir
cleanup_spark_lab() {
  kind delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG"
  rm -f -- "$lab/argo.yaml" "$lab/kubeconfig"
  rmdir "$lab"
}
trap cleanup_spark_lab EXIT
kind create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" \
  --image kindest/node:v1.34.3 --wait 120s
check_spark_lab() {
  [[ $(kubectl config current-context) == "kind-$cluster" ]]
}
check_spark_lab
kubectl config current-context
```

The context must start with `kind-spark-argo-`. Stop if it differs. The other shell's kubeconfig remains untouched.

## 3. Install Argo and the shared Spark resources

```bash
check_spark_lab
bash hack/install-argo.sh "$cluster" "$lab"
docker image inspect spark:4.0.0 >/dev/null 2>&1 || docker pull spark:4.0.0
kind load docker-image --name "$cluster" spark:4.0.0 \
  k8s-canary-router/bridge:dev \
  k8s-canary-router/rollout:2.4.0 k8s-canary-router/rollout:2.5.0
kubectl create namespace operators
kubectl create namespace jobs
kubectl label namespace jobs canary-injection=enabled
kubectl -n jobs create configmap demo-code --from-file="$spark_dir/job.py"
helm install primary dist/spark-operator-2.5.0-preview.tgz -n operators \
  -f "$spark_dir/primary.yaml" --set controller.replicas=0 \
  --set webhook.enable=false --wait
kubectl apply -f "$spark_dir/routing-policy.yaml"
```

The `primary` Helm release provides shared CRDs, permissions and service accounts. Its controller has zero replicas and its webhook is disabled. This prevents an extra writer or defaulter from bypassing the experiment. The `demo-code` ConfigMap supplies the driver program at `/opt/demo/job.py`.

## 4. Inspect the initial stable revision

```bash
check_spark_lab
helm install experiment "$spark_dir/argo/chart" -n operators
kubectl -n operators rollout status deployment/gateway --timeout=120s
kubectl -n operators wait rollout.argoproj.io/spark \
  --for=jsonpath='{.status.phase}'=Healthy --timeout=120s
kubectl -n operators get pods -L rollouts-pod-template-hash
kubectl -n operators get leases
kubectl -n jobs get serviceaccount spark-runner
```

Find two `spark-…` pods, each with three containers, and a separate `gateway` pod. The two leases can have the same holder or different holders. Both should settle on v2.4.0. The script in step 5 waits for both elections to finish.

The API server can take a few more seconds to reach the webhook after its Deployment becomes ready. Wait for a real admission response. These dry runs leave the assignment counter unchanged.

```bash
check_spark_lab
for attempt in {1..30}; do
  if preview=$(kubectl create --dry-run=server -f "$spark_dir/application.yaml" \
      -o jsonpath='{.metadata.labels.canary-candidate}') && [[ $preview == false ]]; then
    break
  fi
  sleep 1
done
[[ $preview == false ]] || { kubectl -n operators logs deployment/gateway --tail=20; exit 1; }
echo "$preview"
kubectl -n jobs get sparkapplications
```

Expect `false` and no stored applications. A transient connection error during startup is safe to retry here. If the check never succeeds, inspect the last gateway log lines before trying again.

## 5. Run the upgrade, abort and promotion

The driver waits up to five minutes between two Spark actions. Let the verifier handle this timed section. Avoid creating other jobs during the run because they change the assignment sequence.

```bash
check_spark_lab
mkdir -p dist
bash "$spark_dir/argo/verify.sh" "$cluster" 2>&1 | tee dist/spark-lab.log
```

Watch for the two binary versions, then the primary and secondary webhook checks. Compare the three fields on the `Before abort` and `After abort` lines. The test waits for a reconciliation on stable **before** forcing Spark to replace the executor. The final `PASS` also requires a fresh job on the promoted revision. The log stays in the ignored `dist/` directory after cleanup.

## 6. Read the evidence

```bash
check_spark_lab
kubectl -n operators get rollout.argoproj.io spark \
  -o custom-columns='PHASE:.status.phase,STABLE:.status.stableRS,CURRENT:.status.currentPodHash'
kubectl -n operators get lease spark-primary spark-secondary \
  -o custom-columns='LEASE:.metadata.name,HOLDER:.spec.holderIdentity'
kubectl -n operators get pods -l app=spark-operator \
  -o custom-columns='POD:.metadata.name,IMAGE:.spec.containers[0].image'
kubectl -n jobs get sparkapplications -L canary-candidate
kubectl -n operators logs deployment/gateway | grep 'routing stable='
kubectl -n operators logs deployment/gateway | grep 'name=canary-job' | grep 'dry=false'
```

- **Rollout.** The phase is `Healthy`, the two revision hashes match and the lease holders correspond to v2.5.0 pods. Each holder identity starts with a pod name followed by an underscore.
- **Jobs.** All three show `COMPLETED` and one attempt. Only `canary-job` still carries `true`. The promoted job has `false` because v2.5.0 is now stable.
- **Admission.** Follow `name=canary-job` across `/mutate`, `/validate` and `/pod`. The first executor uses v2.5.0. After abort, the new executor uses v2.4.0 with `label=true`. The gateway log preserves this history after Argo removes old pods.

For example, these are the relevant fields from one run, with generated names shortened. The executor changes from `exec-1` to `exec-2`. The driver stays in place.

```text
Request    Object                  Label   Webhook version
/mutate    canary-job              true    2.5.0
/validate  canary-job              true    2.5.0
/pod       canary-job-driver       true    2.5.0
/pod       canary-job-…-exec-1     true    2.5.0
           Argo abort and automatic takeover
/mutate    canary-job              true    2.4.0
/validate  canary-job              true    2.4.0
/pod       canary-job-…-exec-2     true    2.4.0
```

## 7. Clean up

Run this once in the lab shell. The trap removes the cluster. Images, the packaged chart and the saved verification log remain local.

```bash
exit
```

If the shell was killed before cleanup, use `kind get clusters` to find the exact name from step 2. Only delete the matching temporary cluster. Keep uniquely named clusters from other runs separate.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| Download or checksum failure | The build fetches both public archives on every build. Check network and proxy settings, then retry. Keep the checksums in [build.sh](../integrations/spark-operator/build.sh) and [install-argo.sh](../hack/install-argo.sh) intact. |
| `image not present locally` | Check `docker image inspect spark:4.0.0` and the three tags in step 3. If the base exists only in the builder cache, run `docker pull spark:4.0.0` and restart from step 2. Use the same Docker engine for kind and the build. |
| `Pending` pods or a driver that never reaches its first action | Check Docker capacity and the most recent `jobs` events. Two drivers and two executors run concurrently. A stalled executor can exhaust the driver's five-minute wait. |
| `Paused` but no 50% assignment | Look for a renewed `spark-secondary` lease on the candidate hash and a ready webhook. The gateway holds new assignments at zero until it can confirm both. |
| `waiting for fresh routing state`, `no endpoints available` or TLS errors | Check gateway readiness, the observed Rollout generation and operator pod readiness. The frontend and backend use separate certificates. Recreate the lab after changing the namespaces or certificates back to the supplied defaults. |
| `Degraded` during the run | Expected immediately after abort. If takeover times out, compare the secondary holder with the stable pod names and inspect the secondary controller logs for `canary-job` in `RUNNING`. |
| The cluster is already gone | The one-command demo prints diagnostics before cleanup. In this lab, save the step 5 output and use the last successful check to locate the failure. Rerun from step 2 with a new cluster. |

For a bug report, include the failing step, tool versions, host architecture and a redacted log excerpt. Omit kubeconfigs, Secret data and rendered charts containing private keys.
