# Spark and Argo Rollouts implementation reference

[End-to-end guide](../../../docs/spark-operator-canary.md) · [Hands-on lab](../../../docs/spark-operator-lab.md) · [Selector patches](../README.md#what-changes-upstream)

Run `make spark-argo-demo` from the repository root to test the full upgrade and rollback. This directory contains the integration for the `spark` Rollout in `operators` and SparkApplications in `jobs`. It uses the standalone router's Go packages directly. Do not install a second labeling webhook over the same resources.

## From proposal to running example

The original design called for coordinated admission, application ownership and rollback. The runnable example keeps the routing label and makes four specific implementation choices.

| Design question | Decision in this repository |
| --- | --- |
| How do the webhook and controller upgrade together? | One Rollout owns the pod template directly. All three containers use the same version. |
| How does the first CREATE reach the correct defaulter? | One gateway labels and forwards the AdmissionReview. The API server never has to order two independent mutating webhooks. |
| How does stable adopt a running job? | Two persistent lease names follow the application groups. Launchers use revision hashes to enter or leave elections. No role watcher or Argo client is compiled into the upstream controller. |
| What makes the rollout abort? | The verifier requests an abort at a known point in a Spark job. Automatic metric gates remain an extension. |

## Components

| Source | Responsibility |
| --- | --- |
| [Build](../build.sh), [v2.4.0 backport](v2.4.0.patch) and [v2.5.0 patch](../partition.patch) | Compile the upstream sources with label selectors and report the patched version and source commit from each binary. |
| [Images](images.sh) and [Dockerfile](Dockerfile) | Package the bridge alone for the gateway and overlay it on both operator images for the Rollout. Reject identical image IDs. |
| [Bootstrap](demo.sh) and [Argo installer](../../../hack/install-argo.sh) | Set up the isolated cluster, webhook policy, shared Spark resources and experiment chart. |
| [Rollout](chart/templates/operator.yaml) and [launchers](cmd/main.go) | Track the pod's revision and start or stop the operator processes eligible for each lease. |
| [Endpoint discovery](cmd/endpoints.go) and [gateway](cmd/gateway.go) | Publish an in-memory route snapshot, forward AdmissionReviews over TLS and combine patches. |
| [Verifier](verify.sh) and [shared job checks](../jobs.sh) | Check running binary versions, application ownership, webhook logs, executor replacement and driver continuity. |

## Who owns a job?

The [Rollout](chart/templates/operator.yaml) runs two replicas. Each pod includes a webhook and two controller launchers. A launcher reads the observed Rollout revision and compares it with its pod's revision hash. Only eligible processes compete for the corresponding Kubernetes Lease. The operator uses its existing leader election before reconciling work.

| Rollout state | Primary lease, false or unlabeled | Secondary lease, true | New canary assignments |
| --- | --- | --- | --- |
| Initial healthy | v2.4.0 | v2.4.0 | 0% |
| Paused at 50% with both leaders ready | v2.4.0 | v2.5.0 | 50% |
| Aborted, after takeover | v2.4.0 | v2.4.0 | 0% |
| Promoted, after takeover | v2.5.0 | v2.5.0 | 0% |

The [launchers](cmd/main.go) keep the names `spark-primary` and `spark-secondary` across revisions. Each lease has a 10-second duration, a 7-second renewal deadline and a 2-second retry interval. Only the primary controller also manages schedules and Spark Connect. An abort makes the stable revision eligible for both leases again. The canary job keeps `canary-candidate: "true"` throughout.

## How admission follows the version

```mermaid
flowchart LR
  K[Kubernetes API server] --> G[Admission gateway]
  R[Argo Rollout] --> G
  L[Leases and ready pods] --> G
  G -->|false| S[Stable webhook]
  G -->|true during split| C[Canary webhook]
  G -->|true after abort| S
  R --> P[Controller launchers]
  P -->|leader election| L
```

The [gateway](cmd/gateway.go) reuses the router's weight calculation and assignment sequence. It labels an incoming application and calls that version's defaulter in one admission request. It checks the response UID and returns the label patch followed by the operator's patch. This avoids depending on the order of two mutating webhooks. Application validation and driver and executor admission follow the same label.

The [endpoint cache](cmd/endpoints.go) refreshes once a second. New canary assignments require a ready secondary leader on the requested revision. On abort, both labels route to the stable webhook. During promotion, a ready webhook on the new stable revision can serve requests while its controller is still waiting for a lease. The gateway verifies backend TLS and fails closed when routing state is unavailable or over five seconds old. The [admission policy](../routing-policy.yaml) protects the application label from changes and rejects conflicting pod label overrides.

## Revision and lease transitions

Every second each launcher compares `POD_HASH`, injected from the pod's `rollouts-pod-template-hash` label, with the revision assigned to its controller. The primary follows `status.stableRS`. While progressing or paused without an abort, the secondary follows `status.currentPodHash` when present. Otherwise it follows the stable revision.

A process that loses eligibility receives SIGTERM and has up to 15 seconds to exit. A newly eligible process starts the normal operator with leader election enabled. Its initial watch can discover an existing running application without waiting for someone to edit it. The launcher never fabricates a lease or rewrites an application to force adoption.

The [test harness](verify.sh) changes all three images in one pod-template patch. It uses the Rollout status subresource to request an abort, retry and resume in the isolated cluster. These are test controls. In an existing deployment, use the rollout tooling that owns those transitions.

## Admission routes and trust boundaries

The [webhook configuration](chart/templates/gateway.yaml) requires both `kubernetes.io/metadata.name=jobs` and `canary-injection=enabled`. It excludes subresources such as `sparkapplications/status`. All three entries use `failurePolicy: Fail` and a 10-second timeout.

| Gateway path | Request | Destination inside the selected operator |
| --- | --- | --- |
| `/mutate` | SparkApplication CREATE or UPDATE | `/mutate-sparkoperator-k8s-io-v1beta2-sparkapplication` |
| `/validate` | SparkApplication CREATE or UPDATE | `/validate-sparkoperator-k8s-io-v1beta2-sparkapplication` |
| `/pod` | Pod CREATE with `sparkoperator.k8s.io/launched-by-spark-operator=true` | `/mutate--v1-pod` |

Only an unlabeled application CREATE consumes a choice, with dry runs previewing the next one. The API server reaches `gateway.operators.svc:443` on container port 8443. The gateway dials the chosen ready pod at port 9443 and verifies its certificate against `spark-webhook.operators.svc`. This second name is the TLS identity even though the connection uses the pod IP. Backend calls have a five-second timeout. The gateway limits requests and responses to 4 MiB.

The demo chart generates separate frontend and backend certificate chains with 30-day validity. Rendered Secrets and Helm release records contain private keys. Keep them out of repository history and issue reports. The standalone chart's `tlsRevision` setting does not rotate these demo certificates.

The [additional RBAC](chart/templates/rbac.yaml) lets both service accounts read the named Rollout. The gateway reads two specific leases and gets or lists pods in `operators`. The operator uses the base chart's service account and permissions plus the demo roles for its leases and backend Secret. Review the combined permission set before reusing these manifests.

## Failure behavior

| Condition | Gateway behavior | Controller behavior |
| --- | --- | --- |
| Rollout read fails or observed generation is stale | The next failed refresh clears the snapshot. Requests fail until a valid refresh. A stalled snapshot also expires after five seconds. | Launchers keep their last role. Normal lease renewal still applies. |
| Candidate leader missing or unready during the split | New unassigned applications receive stable. An explicit or existing `true` request gets HTTP 503 until the candidate is ready or an abort is observed. | A missing endpoint alone does not transfer ownership. |
| Abort observed | Both labels route to the stable webhook. | Stable competes for both leases. Reconciliation of the secondary group can pause during election. |
| Stable webhook ready before the new primary leader | Any ready, non-terminating webhook on the stable revision can serve requests. Without one the gateway fails closed. | A ready webhook confers no controller leadership. |
| Backend denies a request or returns a mismatched UID | The gateway preserves a valid denial. It rejects an invalid response as a webhook error. | No new application is accepted through that request. |

The [transition and patch tests](cmd/gateway_test.go) and [routing tests](cmd/routing_test.go) run under `make check`. Use `make spark-check` to compile both patched operators and test their SparkApplication packages without a cluster. This skips the upstream envtest suite. Use `make spark-argo-images` for a local build without a live test.
