.PHONY: build test lint chart check image demo demo-argo
CHART := charts/k8s-canary-router

build:
	CGO_ENABLED=0 go build -buildvcs=false -trimpath -o bin/router ./cmd/router

test:
	go test -race -count=1 ./...

lint:
	@test -z "$$(gofmt -l cmd internal integrations)" || { gofmt -l cmd internal integrations; exit 1; }
	go vet ./...

chart:
	helm lint --strict $(CHART)
	helm lint --strict integrations/spark-operator/argo/chart
	helm template check $(CHART) -f examples/spark.yaml >/dev/null
	@! helm template check $(CHART) --set weight=101 >/dev/null 2>&1
	@! helm template check $(CHART) --set provider=argo >/dev/null 2>&1
	@! helm template check $(CHART) --set 'webhook.targets[0].resource=*' >/dev/null 2>&1

check: lint test chart

image:
	docker build -t k8s-canary-router:dev .

demo: image
	bash hack/demo.sh

demo-argo: image
	bash hack/demo.sh argo

.PHONY: spark-check spark-image spark-demo
spark-check:
	bash integrations/spark-operator/build.sh check
	bash integrations/spark-operator/build.sh check24

spark-image:
	bash integrations/spark-operator/build.sh image

spark-demo: image
	bash integrations/spark-operator/build.sh demo

.PHONY: spark-argo-images spark-argo-demo
spark-argo-images: spark-image
	bash integrations/spark-operator/build.sh image24
	bash integrations/spark-operator/argo/images.sh

spark-argo-demo: spark-argo-images
	bash integrations/spark-operator/argo/demo.sh
