VERSION ?= v0.1.4-devfixes
REG ?= quay.io/bharathappali/kube-gen-x
PLATFORMS ?= linux/amd64,linux/arm64
# Used by deploy-test / undeploy-test / rerun-test (see docs/multi-instance.md).
TAG ?= $(VERSION)
INSTANCE ?= test

.PHONY: build test images push check-tags deploy deploy-test e2e rerun-test undeploy undeploy-test ui

build: ui
	rm -f bin/controller bin/tools worker/target/release/worker
	cd controller && CGO_ENABLED=0 go build -o ../bin/controller ./cmd/controller
	cd controller && CGO_ENABLED=0 go build -o ../bin/tools ./cmd/tools
	cd worker && cargo build --release

ui:
	cd ui && npm ci && npm run build

test:
	cd controller && go test ./...
	cd worker && cargo test

# Build and push controller, converter, worker, and tools. SKIP_PUSH=1 keeps the images local.
images:
	VERSION=$(VERSION) REG=$(REG) PLATFORMS=$(PLATFORMS) hack/images.sh

push:
	VERSION=$(VERSION) REG=$(REG) PLATFORMS=$(PLATFORMS) hack/images.sh

check-tags:
	hack/check-tags.sh

deploy:
	hack/deploy.sh

deploy-test:
	hack/deploy.sh --instance $(INSTANCE) --tag $(TAG)

e2e:
	hack/e2e.sh $(if $(filter command line environment,$(origin INSTANCE)),--instance $(INSTANCE),)

rerun-test:
	hack/rerun.sh --instance $(INSTANCE) --tag $(TAG)

undeploy:
	hack/undeploy.sh

undeploy-test:
	hack/undeploy.sh --instance $(INSTANCE)
