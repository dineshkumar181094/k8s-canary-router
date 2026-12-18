# Canary the Spark Operator and roll back with a job still running

A new Spark Operator accepts a job, starts a driver and then has to be rolled back. Who handles the next executor request? Who updates the application when the job finishes? And how do you know the old operator didn't submit it twice?

This guide walks through a working example with **Argo Rollouts and two versions of the Kubeflow Spark Operator in one namespace**. The upgrade changes the operator and its webhooks. The Python program, Spark 4.0.0 runtime and application API stay the same.

[Run the demo](#run-the-demo) · [Inspect a live cluster](spark-operator-lab.md) · [Follow a request](#follow-one-application) · [Understand rollback](#roll-back-without-resubmitting) · [Adapt the design](#adapt-the-design)

## Run the demo

### Prerequisites

Start Docker locally. Clone this repository or download and unpack its source archive. Open a terminal in the directory containing the [Makefile](../Makefile). No existing Kubernetes cluster, registry account, Argo CLI, local JVM or Spark installation is required.

| You provide | What the demo uses |
| --- | --- |
| Bash, Make, Git, curl, tar and either `sha256sum` or `shasum` | Fetch and verify pinned public sources, then apply local patches |
| Go 1.25 or later, Helm 3, Docker with Linux containers on arm64 or amd64 | Compile the operators and gateway, build local images and package the chart |
| kind and kubectl | Start an isolated Kubernetes cluster and run the checks |

The reference run used Go 1.25.0, Helm 3.18.0, kind 0.30.0 and kubectl 1.33.1 on arm64. The demo installs Kubernetes 1.34.3 and Argo Rollouts 1.8.4. Allow several GB of disk space for images and Go modules. Two drivers and two executors run alongside the controllers and control plane. Each [sample driver and executor](../integrations/spark-operator/application.yaml) requests one core and 512 MiB of Spark memory before overhead.

Check that the tools can see your local Docker engine.

```sh
docker info --format '{{.OSType}}/{{.Architecture}}'
go version
helm version --short
kind version
kubectl version --client
```

Run the complete test from the repository root.

```sh
make spark-argo-demo
```

The build downloads both upstream source archives on each run. The first run also needs access to Go modules, Docker Hub and Quay. The [installer](../integrations/spark-operator/argo/demo.sh) creates a temporary kind cluster and kubeconfig, loads the images directly into the node and deletes the cluster on exit. It leaves the built images and packaged chart locally. It deliberately removes one test executor to exercise recovery.

To inspect the cluster before and after the test, follow the [hands-on lab](spark-operator-lab.md) instead. For a lighter first run, `make demo-argo` exercises the percentage split and abort using ConfigMaps without building Spark.

### Recognize a successful run

The final output includes these lines. The verifier also prints the versions and source commits read from running containers.

```text
stable-job: driver and executor agree on canary-candidate=false
canary-job: driver and executor agree on canary-candidate=true
Second action complete, sum=499500
Promotion dry-run admission failures: 0 / 18
PASS: two versions, versioned webhooks, automatic rollback takeover and promotion.
```

Compare the `Before abort` and `After abort` lines. Each prints `driver UID / submission ID / submission attempts`. **The first two values must match across the handoff and the third must be 1.** A completed job alone would also be consistent with a restart.

| Application | First controller | Finishing controller | Final label | Expected result |
| --- | --- | --- | --- | --- |
| `stable-job` | v2.4.0 | v2.4.0 | `false` | One submission, completed before abort |
| `canary-job` | v2.5.0 | v2.4.0 | `true` | Same driver, replacement executor, one submission |
| `promoted-job` | v2.5.0 | v2.5.0 | `false` | One submission after promotion |

The verifier observed takeover **12 seconds** after requesting the abort in the automated demo and **14 seconds** in a separate run of the hands-on lab. These observations include polling and checking the running controller. Timing depends on lease renewal, scheduling and API latency. If a check fails, start with the [troubleshooting table](spark-operator-lab.md#troubleshooting).

## Why the operator needs two routing decisions

A `SparkApplication` passes through admission synchronously. Later, controllers receive application and pod events through Kubernetes watches. A Service can send an HTTPS connection to a webhook pod, and the API server can reuse that connection for multiple requests. Even a perfect per-request traffic split would leave both controllers watching the same objects.

This example records a choice once, on application creation, and uses it in both places.

- **Admission** chooses the version that defaults and validates the application and mutates its driver and executor pods.
- **Reconciliation** gives one elected controller responsibility for submitting the application and following its state.

The label `canary-candidate` selects a group of applications. The Rollout decides which revision owns that group. That distinction is what makes a rollback possible without rewriting running applications.

![During rollback, the stable webhook starts serving the true label while the stable controller waits for the secondary lease. The original driver continues running.](images/spark-handoff.svg)

## Build the two revisions

The [build script](../integrations/spark-operator/build.sh) verifies each archive's SHA-256 and applies a small patch in a temporary tree. You can inspect both patches without cloning a separate operator fork.

| Upstream source | Local change | Use in this example |
| --- | --- | --- |
| v2.4.0 at `1199997` | [Controller backport](../integrations/spark-operator/argo/v2.4.0.patch) | Initial stable and rollback target |
| v2.5.0 at `b3cca21` | [Controller and Helm patch](../integrations/spark-operator/partition.patch) | Candidate, then promoted stable |

Both patches add `--application-selector` and `--applications-only`. The [controller walkthrough](../integrations/spark-operator/README.md#what-changes-upstream) explains the changes. A stock operator lacks these ownership checks. Adding the standalone labeling webhook to two unmodified operators would leave them free to reconcile the same job.

The v2.5.0 chart supplies one set of CRDs, RBAC and service accounts. Its own controller is scaled to zero and its webhook is disabled. The [Rollout template](../integrations/spark-operator/argo/chart/templates/operator.yaml) starts two replicas. Each pod runs a `primary` launcher, a `secondary` launcher and a `webhook` container from the same revision. The [gateway](../integrations/spark-operator/argo/chart/templates/gateway.yaml) runs separately. Only the `jobs` namespace opts into this experiment.

## Follow one application

### 1. Read the desired split

The verifier updates all three container images together. Argo creates a candidate revision and pauses at the following [canary step](https://argo-rollouts.readthedocs.io/en/stable/features/canary/).

```yaml
strategy:
  canary:
    maxUnavailable: 0
    maxSurge: 1
    steps:
      - setWeight: 50
      - pause: {}
```

The [weight reader](../internal/provider/argo.go) checks that Argo has observed the current generation. It looks back from `currentStepIndex` for the latest `setWeight`. The [gateway](../integrations/spark-operator/argo/cmd/endpoints.go) waits for a ready secondary lease holder on the candidate revision before using that weight.

At 50%, the [distributor](../internal/admission/handler.go) adds 50 points per eligible create and assigns canary each time the total reaches 100. With a fresh counter the first application goes to stable, the second to canary. A server dry run previews the next choice. A preassigned label bypasses the counter. Each gateway replica has its own sequence.

### 2. Choose the application webhook

The API server sends a `SparkApplication` CREATE to `/mutate`. For the second job the gateway adds this label to the object it forwards to the v2.5.0 defaulter.

```yaml
metadata:
  name: canary-job
  namespace: jobs
  labels:
    canary-candidate: "true"
```

The [gateway code](../integrations/spark-operator/argo/cmd/gateway.go) verifies the response UID, preserves a denial and, on success, prepends the label operation to the operator's JSON Patch. Selection and defaulting share one admission call because [Kubernetes can invoke mutating webhooks in different orders](https://kubernetes.io/docs/concepts/cluster-administration/admission-webhooks-good-practices/#dont-rely-webhook-order). A separate `/validate` call routes using the resulting label.

### 3. Submit once and route every child pod

Both versions can receive watch events. The selector runs before the existing application and pod event filters. The reconciler checks the application again after dequeue, so an old queue entry cannot bypass the selector. Each launcher compares its pod's revision hash with the [observed Rollout](../integrations/spark-operator/argo/cmd/main.go) to decide whether to compete for a [Kubernetes Lease](https://kubernetes.io/docs/concepts/architecture/leases/).

| Controller | Selector | Lease | Role during the pause |
| --- | --- | --- | --- |
| Primary | `canary-candidate!=true` | `spark-primary` | v2.4.0 handles stable and unlabeled apps, schedules and Spark Connect |
| Secondary | `canary-candidate=true` | `spark-secondary` | v2.5.0 handles only matching SparkApplications |

The operator propagates the label to driver and executor pods. The gateway sends matching pod creates to `/pod` without making another percentage decision. The [admission policy](../integrations/spark-operator/routing-policy.yaml) rejects changes to the application's assignment and conflicting driver, executor or Spark configuration labels.

## Roll back without resubmitting

The [PySpark job](../integrations/spark-operator/job.py) counts 1,000 rows, then waits for a file in the driver container. This leaves a real job running at a predictable point in the test.

1. **Record identity.** The [verifier](../integrations/spark-operator/argo/verify.sh) checks both sides of admission and the submitting controllers, records the canary driver's UID and submission details, then lets the stable job finish.
2. **Abort.** The verifier sets `status.abort=true` on the test Rollout. Argo reports `Degraded`. Once the gateway observes the abort, new assignments go to stable and v2.4.0 serves the existing `true` label too.
3. **Observe automatic takeover.** The candidate leaves the secondary election. Stable becomes eligible for both leases. The new secondary controller acquires `spark-secondary` and reconciles `canary-job` in `RUNNING` state. The test waits for that evidence before touching the application or executor. It makes no manual lease edits, selector changes or controller scaling calls.
4. **Exercise recovery.** The verifier annotates the application and removes its first executor. The driver requests a replacement. The v2.4.0 webhook must handle the update and the replacement pod with `label=true`. The driver then sums 0 through 999 and returns `499500`. The [job checks](../integrations/spark-operator/jobs.sh) compare both IDs and the attempt count again.

The test **requests the abort explicitly**. The gateway and controllers handle the resulting transition automatically. No metric-based failure detector runs in this example.

## Retry and promote

After the adopted job finishes, the verifier clears the abort flag, waits for the 50% pause again and releases it. Argo makes v2.5.0 stable. The new stable revision takes both leases and the weight returns to zero. A new `false` assignment now goes to **v2.5.0**.

Webhook readiness and controller leadership can change at different times. During promotion a ready webhook on the new stable revision can serve requests while its controller waits for the primary lease. The verifier samples admission with 18 server-side dry runs and then submits `promoted-job`. Those probes would catch a sustained gap but cannot establish continuous availability.

## Adapt the design

| Goal | Starting point |
| --- | --- |
| Assign labels to a different namespaced resource | Configure [the standalone chart](../charts/k8s-canary-router/values.yaml) with its exact API group, version and plural resource. Use [the router contract](implementation.md) to decide how consumers handle missing labels, updates and stale weights. |
| Add this behavior to another operator | Filter both parent and child events, recheck queued work, propagate the assignment, elect a writer for each group, and prove that a new writer can resume existing work. Keep singleton controllers under one owner. |
| Try a different rollout system | See [provider and integration boundaries](implementation.md#other-rollout-systems) for what can be reused with Flagger or Flux and what still needs implementation. |
| Trigger aborts from metrics | Add [Argo analysis](https://argo-rollouts.readthedocs.io/en/stable/features/analysis/) after defining per-revision webhook errors, submission failures and sample-size requirements. Exercise failed and inconclusive analysis separately. No analysis templates ship here. |

### Before using this with real workloads

- **Handle old assignments.** A later candidate can inherit long-running jobs still labeled `true`. Drain those jobs before the next rollout or design revision-specific ownership.
- **Test failures separately.** An abort and an unexpected pod loss are different events. A failed candidate lookup blocks requests for that candidate while the split remains active. It does not authorize stable to take over. Leader election alone cannot fence an isolated writer or guarantee exactly-once submission after a crash.
- **Review shared resources.** Both versions must understand the same CRDs, existing status and RBAC. Test schema and permission changes independently. The example exercises SparkApplication admission, not scheduled application admission.
- **Protect the control plane.** The demo uses one gateway, short-lived TLS material and fixed names. Plan redundancy, certificate rotation and network access. Restrict who can supply an initial routing label. See the [implementation reference](../integrations/spark-operator/argo/README.md) for failure behavior and trust boundaries.
