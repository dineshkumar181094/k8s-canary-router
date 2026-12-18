# Canary the Spark Operator in one namespace

Run two controllers against the same namespace and check that each Spark application has one writer. The example submits two real PySpark jobs, stops the candidate controller while its job is running, and verifies that the primary finishes that job without a second submission.

## Run the example

Start the demo from the router repository root.

```sh
make spark-demo
```

Install Go 1.25+, Docker, kind, Helm 3, kubectl, Git, curl, tar, Make and Bash. The first build downloads Go dependencies and the public Spark runtime. Allow several GB of free disk space and enough Docker memory for two Spark drivers and two executors. The example was tested with kind v0.30.0, Kubernetes v1.34.3 and Spark 4.0.0. It uses a temporary kubeconfig and deletes its cluster on exit.

A successful run includes these lines. The IDs vary on each run.

```text
stable-job: driver and executor agree on canary-candidate=false
canary-job: driver and executor agree on canary-candidate=true
Second action complete, sum=499500
PASS: stable completed the running canary job with its original driver and one submission.
```

Both controllers run the same patched image in this experiment. For two operator versions, version-specific webhooks and automatic takeover after an Argo abort, run [the Argo Rollouts demo](../../docs/spark-operator-canary.md) with `make spark-argo-demo`.

## What changes upstream

The [patch](partition.patch) applies to [Kubeflow Spark Operator v2.5.0](https://github.com/kubeflow/spark-operator/releases/tag/v2.5.0), pinned to [commit b3cca21](https://github.com/kubeflow/spark-operator/commit/b3cca21e7889986e921de211401db6fea2f650c7). It adds two opt-in controller settings. No Argo API types, CRD changes or extra Go dependencies are required.

| Setting | Primary | Candidate |
| --- | --- | --- |
| `controller.applicationSelector` | `canary-candidate!=true` | `canary-candidate=true` |
| `controller.applicationsOnly` | `false` | `true` |
| Leader election lease | `primary-controller-lock` | `candidate-controller-lock` |
| Shared admission webhook | Enabled | Disabled |

The corresponding flags are `--application-selector` and `--applications-only`. By default the selector matches every application and the full controller set runs. The primary selector includes existing unlabeled applications under [Kubernetes label selector semantics](https://kubernetes.io/docs/concepts/overview/working-with-objects/labels/).

The selector runs before the existing application event filter, which can update status when a spec changes. It also filters pod events. The reconciler checks ownership again when fetching an application, including work already in its queue. The shared informer cache remains complete so that the schedule controller can see children assigned to either version. Only primary runs the scheduled application and Spark Connect controllers.

The upstream operator propagates application labels to driver and executor pods. The [demo admission policy](routing-policy.yaml) keeps the assignment immutable and rejects reserved driver, executor and Spark configuration overrides. It requires Kubernetes 1.30+ and applies to the opted-in `jobs` namespace. A caller can still supply an initial assignment. Protect that choice separately in untrusted environments.

## Walk through the handoff

1. [Install both controller releases](demo.sh) with [primary](primary.yaml) and [candidate](candidate.yaml) values. One shared webhook handles Spark defaulting and validation. It never needs the router to run first.
2. The [router configuration](router.yaml) selects only `SparkApplication` creates. A single router replica at 50% sends the first create to stable and the second to canary. A server dry run checks admission without spending a slot.
3. Both jobs run [the same program](job.py) on a driver and an executor. Each counts 1,000 rows and waits. The [verification script](verify.sh) checks application and pod labels, controller logs, submission counts and the original driver UID. The stable job then finishes.
4. The script sets the weight to zero, waits for the router rollout, scales the candidate controller to zero and waits until its pods are gone. Only then does it remove the primary selector. The new primary process lists the running application on startup.
5. The test waits for primary to reconcile the canary application. The driver performs a second distributed action and returns 499500. Both applications must reach `COMPLETED` with one submission each. The canary driver UID and submission ID must match the values recorded before handoff.

## Build and review without a cluster

| Command | Result |
| --- | --- |
| `make spark-check` | Verify both public archives by SHA-256, apply each patch in a temporary tree, lint the v2.5.0 Helm configurations, run SparkApplication package tests and compile both operators. The upstream envtest suite is excluded. |
| `make spark-image` | Run the package checks, build `k8s-canary-router/spark-operator:2.5.0-preview` for the local Docker engine and package the patched chart as `dist/spark-operator-2.5.0-preview.tgz`. |
| `make spark-demo` | Build the images and chart, run the live test, then remove the temporary cluster. |

The [build script](build.sh) discards the upstream checkout. The operator image uses the public Spark runtime, the patched binary, the upstream entrypoint and its license. The demo values use local image tags and `imagePullPolicy: Never`. Load the image into your test nodes before installing those values outside the example.

## Scope and limitations

- This is a **controlled handoff** in an isolated cluster. The script assumes the old writer can be stopped and its termination observed. It does not fence a partitioned node, recover a crash during submission, or provide automatic failover on lease expiry.
- This demo uses a fixed percentage. In `make demo-argo`, an Argo abort changes future ConfigMap assignments only. The [two-version Spark integration](argo/README.md) also coordinates ownership of existing applications.
- Keep new creates quiescent during the controlled handoff if clients can supply explicit canary labels. Before the next rollout, drain or account for jobs still carrying an earlier canary assignment.
- Both controllers share Spark admission and cluster-wide resources. This experiment tests the controller path. It does not exercise changes to the webhook binary, CRDs or common RBAC.
- The policies and service accounts shown here are for a disposable cluster. Use RBAC and admission policies to enforce authorization independently of routing.
