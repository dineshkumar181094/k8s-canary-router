# How the router works

This page covers the standalone Helm chart. The [two-version Spark guide](spark-operator-canary.md) shows how a separate gateway reuses the routing code and adds version-specific admission and lease-based controller handoff.

The router makes one decision for a new object. The API server stores the resulting label, and downstream consumers interpret it. The router never lists previously assigned objects or rewrites them when the percentage changes.

## Request path

1. The API server matches the chart's namespace selector and resource rules. By default, it calls the webhook for ConfigMap creates in namespaces labeled `canary-injection=enabled`.
2. The [admission handler](../internal/admission/handler.go) reads the request UID, operation, namespace, subresource, dry-run flag and object metadata. It skips updates, subresources, cluster-scoped requests and preassigned objects.
3. The handler reads one in-memory snapshot from the selected provider. No Kubernetes API request is made by the admission handler.
4. The handler sends an AdmissionReview with the same UID and a JSON Patch. If the object has no labels, it creates the map. Otherwise it adds just one escaped label key. The object spec is never serialized back into the patch.

This decoded patch adds `delivery.example.org/canary` to an existing labels map. JSON Pointer represents the slash in the key as `~1`.

```json
[{"op":"add","path":"/metadata/labels/delivery.example.org~1canary","value":"true"}]
```

The webhook accepts v1 AdmissionReviews up to 4 MiB. It returns an HTTP error for a malformed request. The API server applies the configured failure policy on webhook transport or protocol errors.

## Assignment rule

Each eligible request adds the current percentage to a running total. At 100 or above, the request goes to canary and the counter keeps the remainder. At 25%, this gives the following sequence.

| Request | Running total before selection | Assignment | Remainder |
| --- | ---: | --- | ---: |
| 1 | 25 | Stable | 25 |
| 2 | 50 | Stable | 50 |
| 3 | 75 | Stable | 75 |
| 4 | 100 | Canary | 0 |

The counter is protected by a mutex. A dry run reads the next choice without advancing it. An explicit label takes precedence and consumes no slot. Fractional progress carries across weight changes for the lifetime of the process.

Each replica has one independent sequence across **all** configured targets and namespaces. At fixed weight, a single uninterrupted replica selects exactly the configured percentage of every 100 eligible requests. Replicas, restarts, retries and rejected admissions affect the distribution of stored objects. Do not use this counter for billing, fairness between tenants or security decisions.

## Weight providers

The [provider interface](../internal/provider/provider.go) returns a weight in the inclusive range 0–100 and a signal indicating whether it is available.

- **Fixed** reads a startup flag. It needs no Kubernetes API token.
- **Argo** uses the pod's mounted CA and rotating service account token. A namespaced Role grants only `get` on the configured Rollout. For a different Rollout namespace, Helm must be able to create the Role and RoleBinding there.

The [Argo adapter](../internal/provider/argo.go) supports [stepped canary strategies](https://argo-rollouts.readthedocs.io/en/stable/features/canary/). It reads the desired percentage, which can differ from the traffic fraction observed by a service mesh. It does not evaluate AnalysisRuns, calculate percentages from replica counts, check downstream controller readiness or implement blue-green promotion.

| Observed state | Assignment for new objects |
| --- | --- |
| Progressing or paused, current generation, distinct stable and current revisions | Last `setWeight` at or before the current step |
| Paused before the first weight, missing index or end of steps | Stable |
| Aborted, degraded, healthy, unknown phase or identical revisions | Stable |
| Initial read pending, generation mismatch, API error, invalid response or expired snapshot | Stable with provider availability set to zero |
| Webhook unavailable and failure policy set to Ignore | Kubernetes may admit an unlabeled object |

A successful poll atomically replaces the previous snapshot. A failed poll immediately publishes an unavailable snapshot. If the poller stalls, a snapshot expires after three polling intervals. New requests can still receive the previous weight until the router observes an abort or falls back to stable. A reachable API with an unchanged status cannot prove that the external rollout controller is healthy.

To add another provider, implement `Source.Current()`, keep remote reads in a background loop, and register the provider in [the executable](../cmd/router/main.go). Include tests for pauses, completion, aborts, missing data, stale generations and concurrent readers. Update the chart schema and grant only the permissions needed by that provider.

## Other rollout systems

The standalone router consumes a percentage. The Spark integration also needs to know which revision can serve each webhook and which revision can compete for each lease. A weight of zero alone is ambiguous. It can mean the old revision survived an abort or the new revision finished promotion.

| System | What works here | What an integration would need |
| --- | --- | --- |
| Fixed percentage | `provider: fixed` and `weight: 20` assign every fifth eligible create on a fresh replica. | An external workflow must change the percentage and coordinate existing work. The [controlled Spark demo](../integrations/spark-operator/README.md) shows one approach. |
| Argo Rollouts | `provider: argo` reads a stepped canary. The separate [Spark bridge](../integrations/spark-operator/argo/cmd/main.go) also reads revision hashes, phase and abort status. | Match the example's stepped strategy and pod identity scheme. The Spark bridge is specific to the demo Rollout and namespaces. |
| Flagger | No built-in provider. [Flagger's primary and target workloads](https://docs.flagger.app/usage/how-it-works) offer a possible source of revision identity. | Implement and test a provider for the chosen Flagger strategy. Map its observed weight, workload identities, promotion and rollback to the gateway and elections. A traffic percentage alone cannot identify a safe writer. |
| Flux | No Flux weight provider or tested Flux deployment is included. [Flux Kustomizations](https://fluxcd.io/flux/components/kustomize/kustomizations/) can reconcile desired manifests from source. | Use a fixed weight or pair GitOps with a supported live rollout source. Decide which controller owns each mutable field so reconciliation does not undo rollout changes. A Git revision by itself gives no live canary percentage. |

For a new adapter, first reproduce the standalone test with disposable objects at 0%, a paused intermediate weight and an abort. Then move to an operator test. Prove that an already assigned object reaches the intended webhook, that exactly one controller submits it, and that takeover preserves its identity when the new revision disappears. Include a failed observation in the test. Loss of an API response must never grant a second writer permission to act.

## Consumer contract

Treat the exact string `"true"` as canary and route all other values, including a missing label, to stable. Both controllers should enforce the same rule on queued work as well as watch events. A user who can create or update an object may also be able to select a version. Use a separate validation policy if assignments must be immutable or limited to trusted callers.

Kubernetes [does not guarantee mutating webhook order](https://kubernetes.io/docs/concepts/cluster-administration/admission-webhooks-good-practices/#dont-rely-webhook-order). A second mutating webhook may run before the assignment exists. If defaulting must run on the selected version, make the selection and defaulting one coordinated operation or assign the label before admission. Validate the persisted result.

For Spark, label the application once and propagate the label to driver and executor pods before admission. Keep a single writer for scheduled applications. On abort, stop new canary assignments and let the new owner rediscover running applications after acquiring its lease. The [sample Spark configuration](../examples/spark.yaml) only configures assignment. The [complete integration](spark-operator-canary.md#roll-back-without-resubmitting) also handles controller ownership.

## Operating the chart

The HTTPS webhook listens on port 8443. The Service exposes only port 443. The HTTPS health probe checks that the server can respond even when the provider is unavailable, allowing the stable fallback to keep working. Restrict access to the webhook and the separate plaintext metrics port 8080 to trusted clients.

| Metric | Interpretation |
| --- | --- |
| `canary_router_provider_up` | 1 when a current provider snapshot is available |
| `canary_router_weight_percent` | Current routing percentage, including zero during fallback |
| `canary_router_assignments_total{target="stable"}` | Stable patches issued, excluding dry runs |
| `canary_router_assignments_total{target="canary"}` | Canary patches issued, excluding dry runs |

Alert on persistent provider unavailability. Monitor admission failures at the API server as well. Requests that never reach the webhook cannot appear in its counters.

### TLS lifecycle

Helm generates a private CA and a serving key pair during installation. The CA private key is discarded. The Secret and Helm release data contain the serving private key, so restrict access to both. Never commit rendered templates. A live Helm upgrade looks up and reuses the Secret while `tlsRevision` is unchanged. An offline `helm template` render generates fresh material each time.

Inspect the expiry of a release named `demo` and rotate before the 365-day serving certificate expires.

```sh
kubectl -n routing get secret demo-router-tls -o jsonpath='{.data.tls\.crt}' \
  | openssl base64 -d -A | openssl x509 -noout -enddate
helm upgrade demo ./charts/k8s-canary-router -n routing --reuse-values --set-string tlsRevision=2 --wait
```

Choose a new revision on each rotation. This replaces both the trust bundle and serving certificate. The chart does not coordinate an overlapping trust window. During the change, `Ignore` can admit unlabeled objects and `Fail` can temporarily block matching creates. Plan a maintenance window or use managed certificate distribution for continuous availability.
