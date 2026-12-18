# k8s-canary-router

Give a percentage of new Kubernetes objects to a canary controller. The router adds a label on creation, so the same assignment is visible to admission policies, controllers and operators throughout the object's lifetime.

**[Canary the Spark Operator and roll back with a job still running](docs/spark-operator-canary.md)** walks through the full implementation. Use the [hands-on kind lab](docs/spark-operator-lab.md) to inspect admission, controller leases and the original driver's identity during a two-version upgrade.

For example, with one router replica and a fixed weight of 20%, the fifth and tenth eligible requests get `canary-candidate: "true"`. The other eight get `"false"`. An existing assignment is left alone.

```mermaid
flowchart LR
  A[Fixed percentage] --> W[Local weight]
  B[Argo Rollout] -->|Periodic GET| W
  K[Kubernetes API server] -->|CREATE| H[Admission webhook]
  W --> H
  H -->|JSON patch| L{canary-candidate}
  L -->|false| S[Stable consumer]
  L -->|true| C[Canary consumer]
```

The router only assigns labels. Your controllers must agree on which objects they own, how to handle missing labels and how to take over existing work after a rollback.

## Try it locally

Choose one command from the repository root. Each demo creates a fresh kind cluster, uses a temporary kubeconfig and removes the cluster on exit.

| What you want to try | Command | How to recognize success |
| --- | --- | --- |
| Assign a fixed percentage of ConfigMaps | `make demo` | 2 of 10 assigned to canary, namespace and label checks pass |
| Read a live [Argo Rollout](examples/rollout.yaml) | `make demo-argo` | 5 of 10 during the pause, 0 of 10 after abort |
| Split Spark applications between [two controllers of one version](integrations/spark-operator/README.md) | `make spark-demo` | Controlled handoff preserves the driver and submission ID |
| [Upgrade, abort and promote the Spark Operator](docs/spark-operator-canary.md) | `make spark-argo-demo` | Both versions handle admission, stable takes over automatically and three jobs finish once each |

All demos use Docker, kind, kubectl, Helm 3, Bash and Make. Argo installation uses curl and a SHA-256 utility. The Spark demos also require Go 1.25+, Git and tar. See the [tested versions and prerequisites](docs/spark-operator-canary.md#prerequisites).

For the complete Spark example, run this single command. It builds the patched v2.4.0 and v2.5.0 operators and installs its own admission gateway.

```sh
make spark-argo-demo
```

The standalone chart supports fixed weights and stepped Argo Rollouts. See [other rollout systems](docs/implementation.md#other-rollout-systems) for the boundary between a weight provider, a controller integration and GitOps deployment.

## Install the standalone router on a test cluster

The following commands use your current Kubernetes context. Skip this section when running the disposable demos.

Build with `make image`. For an existing kind cluster, use `kind load docker-image k8s-canary-router:dev --name YOUR_CLUSTER`. For other clusters, set `image.repository` and `image.tag` to an image accessible to the nodes. The chart defaults to the locally built tag.

```sh
helm install demo ./charts/k8s-canary-router \
  --namespace routing --create-namespace --set weight=20 --wait
kubectl create namespace jobs
kubectl label namespace jobs canary-injection=enabled
for i in $(seq 1 10); do
  kubectl -n jobs create configmap "sample-$i"
done
kubectl -n jobs get configmaps -L canary-candidate
```

Only opted-in namespaces are eligible. The release namespace, `kube-system`, `kube-public` and `kube-node-lease` are excluded. The default target is core/v1 ConfigMaps. Use exact group, version and plural resource names to select other namespaced objects.

### Read an existing Argo Rollout

```sh
helm upgrade demo ./charts/k8s-canary-router -n routing --reuse-values \
  --set provider=argo --set argo.name=sample --set argo.namespace=default --wait
```

The service account gets `get` permission for that single Rollout. Every five seconds the provider checks its generation, phase, revision hashes, abort flag and step index. A pause or analysis step inherits the preceding `setWeight`. An abort, completed rollout, unreadable source or stale snapshot selects stable for new objects.

For Spark, start with [these Helm values](examples/spark.yaml). They select `SparkApplication` creates only. The example assumes that your operator already implements label-aware reconciliation. Installing this chart alone cannot split ownership between two stock operators.

## Observe and uninstall the standalone router

```sh
kubectl -n routing logs deploy/demo-router
kubectl -n routing port-forward deploy/demo-router 8080:8080
# In another terminal
curl -fsS http://127.0.0.1:8080/metrics
```

Remove the webhook and its namespace opt-in when done. These commands leave the sample objects in place.

```sh
kubectl label namespace jobs canary-injection-
helm uninstall demo -n routing
```

## Before using real workloads

- A dry run previews the next assignment without consuming it. Each replica has a separate counter, so small batches across replicas can differ from the target percentage.
- The default webhook failure policy is `Ignore`. If the webhook is unreachable, an object may be admitted without a label. Your stable consumer should handle that case.
- Callers can supply their own label. Treat it as routing metadata and never grant privileges based on it.
- The chart generates a serving certificate valid for 365 days. Plan renewal before expiry.

See [implementation and operating notes](docs/implementation.md) for the exact contract, limitations and provider extension points. See [all Helm settings](charts/k8s-canary-router/values.yaml).

## Develop

Go 1.25 or newer is required for local tests. The router uses only the Go standard library.

```sh
make check   # formatting, vet, race tests, chart checks
make build   # local binary in bin/router
make image   # local Docker image
```

Licensed under [Apache 2.0](LICENSE).
