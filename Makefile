# Image URL to use all building/pushing image targets
# Image repository of this repository's operator image. The image workflow publishes to
# ghcr.io/<owner>/<repo> (lower-cased), so a fork overrides IMAGE_REPO, e.g.
# make build-installer IMAGE_REPO=ghcr.io/squiderp/mssql-operator.
# For a deployment pin the digest printed in the image workflow's job summary:
# make build-installer IMG=ghcr.io/<owner>/mssql-operator@sha256:<digest>
IMAGE_REPO ?= ghcr.io/dijarvrella/mssql-operator
IMG ?= $(IMAGE_REPO):main

# Get the currently used golang install path (in GOPATH/bin, unless GOBIN is set)
ifeq (,$(shell go env GOBIN))
GOBIN=$(shell go env GOPATH)/bin
else
GOBIN=$(shell go env GOBIN)
endif

# CONTAINER_TOOL defines the container tool to be used for building images.
# Be aware that the target commands are only tested with Docker which is
# scaffolded by default. However, you might want to replace it to use other
# tools. (i.e. podman)
CONTAINER_TOOL ?= docker

# Setting SHELL to bash allows bash commands to be executed by recipes.
# Options are set to exit when a recipe line exits non-zero or a piped command fails.
SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

.PHONY: all
all: build

##@ General

# The help target prints out all targets with their descriptions organized
# beneath their categories. The categories are represented by '##@' and the
# target descriptions by '##'. The awk command is responsible for reading the
# entire set of makefiles included in this invocation, looking for lines of the
# file as xyz: ## something, and then pretty-format the target and help. Then,
# if there's a line with ##@ something, that gets pretty-printed as a category.
# More info on the usage of ANSI control characters for terminal formatting:
# https://en.wikipedia.org/wiki/ANSI_escape_code#SGR_parameters
# More info on the awk command:
# http://linuxcommand.org/lc3_adv_awk.php

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ Development

.PHONY: manifests
manifests: controller-gen ## Generate WebhookConfiguration, ClusterRole and CustomResourceDefinition objects.
	"$(CONTROLLER_GEN)" rbac:roleName=manager-role crd paths="./api/...;./internal/instanceset/...;./internal/group/...;./internal/rg/...;./internal/move/..." output:crd:artifacts:config=config/crd/bases output:rbac:artifacts:config=config/rbac
	"$(CONTROLLER_GEN)" rbac:roleName=legacy-manager-role webhook paths="./internal/controller/...;./internal/webhook/..." output:rbac:artifacts:config=config/legacy/rbac output:webhook:artifacts:config=config/legacy/webhook

.PHONY: generate
generate: controller-gen ## Generate code containing DeepCopy, DeepCopyInto, and DeepCopyObject method implementations.
	"$(CONTROLLER_GEN)" object:headerFile="hack/boilerplate.go.txt" paths="./..."

.PHONY: fmt
fmt: ## Run go fmt against code.
	go fmt ./...

.PHONY: vet
vet: ## Run go vet against code.
	go vet ./...

.PHONY: test
# GO_TEST_ARGS: extra go test flags (CI: -timeout 20m -json); empty = go test's defaults.
GO_TEST_ARGS ?=

test: manifests generate fmt vet setup-envtest ## Run tests.
	KUBEBUILDER_ASSETS="$(shell "$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path)" go test $(GO_TEST_ARGS) $$(go list ./... | grep -v /e2e) -coverprofile cover.out

# TODO(user): To use a different vendor for e2e tests, modify the setup under 'tests/e2e'.
# The default setup assumes Kind is pre-installed and builds/loads the Manager Docker image locally.
# CertManager is installed by default; skip with:
# - CERT_MANAGER_INSTALL_SKIP=true
KIND_CLUSTER ?= mssql-operator-test-e2e

.PHONY: setup-test-e2e
setup-test-e2e: ## Set up a Kind cluster for e2e tests if it does not exist
	@command -v $(KIND) >/dev/null 2>&1 || { \
		echo "Kind is not installed. Please install Kind manually."; \
		exit 1; \
	}
	@case "$$($(KIND) get clusters)" in \
		*"$(KIND_CLUSTER)"*) \
			echo "Kind cluster '$(KIND_CLUSTER)' already exists. Skipping creation." ;; \
		*) \
			echo "Creating Kind cluster '$(KIND_CLUSTER)'..."; \
			$(KIND) create cluster --name $(KIND_CLUSTER) ;; \
	esac

.PHONY: test-e2e
test-e2e: setup-test-e2e manifests generate fmt vet ## Run the e2e tests. Expected an isolated environment using Kind.
	KIND=$(KIND) KIND_CLUSTER=$(KIND_CLUSTER) go test -tags=e2e ./test/e2e/ -v -ginkgo.v -timeout 45m
	$(MAKE) cleanup-test-e2e

.PHONY: cleanup-test-e2e
cleanup-test-e2e: ## Tear down the Kind cluster used for e2e tests
	@$(KIND) delete cluster --name $(KIND_CLUSTER)

.PHONY: lint
lint: golangci-lint ## Run golangci-lint linter
	"$(GOLANGCI_LINT)" run

.PHONY: lint-fix
lint-fix: golangci-lint ## Run golangci-lint linter and perform fixes
	"$(GOLANGCI_LINT)" run --fix

.PHONY: lint-config
lint-config: golangci-lint ## Verify golangci-lint linter configuration
	"$(GOLANGCI_LINT)" config verify

##@ Build

.PHONY: build
build: manifests generate fmt vet ## Build manager binary.
	go build -o bin/manager cmd/main.go

.PHONY: run
run: manifests generate fmt vet ## Run a controller from your host.
	go run ./cmd/main.go

# If you wish to build the manager image targeting other platforms you can use the --platform flag.
# (i.e. docker build --platform linux/arm64). However, you must enable docker buildKit for it.
# More info: https://docs.docker.com/develop/develop-images/build_enhancements/
.PHONY: docker-build
docker-build: ## Build docker image with the manager.
	$(CONTAINER_TOOL) build -t ${IMG} .

.PHONY: docker-push
docker-push: ## Push docker image with the manager.
	$(CONTAINER_TOOL) push ${IMG}

# PLATFORMS defines the target platforms for the manager image be built to provide support to multiple
# architectures. (i.e. make docker-buildx IMG=myregistry/mypoperator:0.0.1). To use this option you need to:
# - be able to use docker buildx. More info: https://docs.docker.com/build/buildx/
# - have enabled BuildKit. More info: https://docs.docker.com/develop/develop-images/build_enhancements/
# - be able to push the image to your registry (i.e. if you do not set a valid value via IMG=<myregistry/image:<tag>> then the export will fail)
# To adequately provide solutions that are compatible with multiple platforms, you should consider using this option.
PLATFORMS ?= linux/arm64,linux/amd64,linux/s390x,linux/ppc64le
.PHONY: docker-buildx
docker-buildx: ## Build and push docker image for the manager for cross-platform support
	# copy existing Dockerfile and insert --platform=${BUILDPLATFORM} into Dockerfile.cross, and preserve the original Dockerfile
	sed -e '1 s/\(^FROM\)/FROM --platform=\$$\{BUILDPLATFORM\}/; t' -e ' 1,// s//FROM --platform=\$$\{BUILDPLATFORM\}/' Dockerfile > Dockerfile.cross
	- $(CONTAINER_TOOL) buildx create --name mssql-operator-builder
	$(CONTAINER_TOOL) buildx use mssql-operator-builder
	- $(CONTAINER_TOOL) buildx build --push --platform=$(PLATFORMS) --tag ${IMG} -f Dockerfile.cross .
	- $(CONTAINER_TOOL) buildx rm mssql-operator-builder
	rm Dockerfile.cross

.PHONY: build-installer
build-installer: manifests generate kustomize ## Generate a consolidated YAML with CRDs and deployment.
	mkdir -p dist
	cd config/manager && "$(KUSTOMIZE)" edit set image controller=${IMG}
	"$(KUSTOMIZE)" build config/default > dist/install.yaml

##@ Dev cluster test kit (SQLOP-15, docs/dev-cluster-testing.md)

# Variants of deploy/dev rendered into deploy/dev/rendered/<variant>.yaml (checked in; CI checks they
# are current). The operator image there is a zero-digest placeholder; dev-manifest fills it.
DEV_VARIANTS ?= base existing-nodes oms-dev planned-moves planned-moves-resync small-members resource-governor kind kind-planned-moves kind-planned-moves-resync
DEV_VARIANT ?= base
DEV_PLACEHOLDER_IMAGE := ghcr.io/dijarvrella/mssql-operator@sha256:0000000000000000000000000000000000000000000000000000000000000000
DEV_OUT ?= _out/devcluster

.PHONY: dev-render
dev-render: kustomize ## Render every deploy/dev variant into deploy/dev/rendered/.
	@mkdir -p deploy/dev/rendered
	@for v in $(DEV_VARIANTS); do \
		{ echo "# GENERATED by 'make dev-render' from deploy/dev/$$v. Do not edit."; \
		  echo "# The operator image is a placeholder: use 'make dev-manifest DEV_VARIANT=$$v DEV_OPERATOR_IMAGE=<repo>@sha256:<digest>'."; \
		  "$(KUSTOMIZE)" build deploy/dev/$$v || exit 1; } > deploy/dev/rendered/$$v.yaml || exit 1; \
		echo "rendered deploy/dev/rendered/$$v.yaml"; \
	done

.PHONY: dev-render-check
dev-render-check: dev-render ## Fail when deploy/dev/rendered is not current.
	@git diff --exit-code -- deploy/dev/rendered || { echo "deploy/dev/rendered is stale: run make dev-render and commit"; exit 1; }
	@test -z "$$(git status --porcelain -- deploy/dev/rendered)" || { echo "untracked files in deploy/dev/rendered"; exit 1; }

.PHONY: dev-manifest
dev-manifest: dev-render ## Write $(DEV_OUT)/$(DEV_VARIANT).yaml with DEV_OPERATOR_IMAGE (repo@sha256:digest) filled in.
	@case "$(DEV_OPERATOR_IMAGE)" in *@sha256:????????????????????????????????????????????????????????????????) ;; \
		*) echo "DEV_OPERATOR_IMAGE must be <repo>@sha256:<64 hex>, got '$(DEV_OPERATOR_IMAGE)'"; exit 1;; esac
	@case "$(DEV_OPERATOR_IMAGE)" in *@sha256:0000000000000000000000000000000000000000000000000000000000000000) \
		echo "DEV_OPERATOR_IMAGE is the placeholder digest"; exit 1;; esac
	@mkdir -p $(DEV_OUT)
	@sed 's#$(DEV_PLACEHOLDER_IMAGE)#$(DEV_OPERATOR_IMAGE)#' deploy/dev/rendered/$(DEV_VARIANT).yaml > $(DEV_OUT)/$(DEV_VARIANT).yaml
	@echo "wrote $(DEV_OUT)/$(DEV_VARIANT).yaml (operator image $(DEV_OPERATOR_IMAGE))"

.PHONY: dev-kit-test
dev-kit-test: ## Offline tests of the kit's preflight, install checks and network-cut tools (stubbed kubectl, no cluster).
	bash test/devcluster/hack/test-preflight.sh
	bash test/devcluster/hack/test-install.sh
	bash test/devcluster/hack/test-netcut.sh

.PHONY: dev-kit-lint
dev-kit-lint: ## shellcheck the kit scripts and vet sqlkit.
	cd test/devcluster && shellcheck -S warning -x -P .:lib *.sh lib/*.sh tests/*.sh hack/*.sh
	@# The kit never switches or relies on the current context (docs/dev-cluster-testing.md).
	@! grep -n -E 'use-context|current-context' test/devcluster/*.sh test/devcluster/lib/*.sh test/devcluster/tests/*.sh || \
		{ echo "the kit must not use or change the current context"; exit 1; }
	@! grep -n -E '(^|[^_a-zA-Z])kubectl ' test/devcluster/*.sh test/devcluster/tests/*.sh | grep -v -- '--context' || \
		{ echo "scripts call kubectl only with --context (through k() or the preflight)"; exit 1; }
	go vet ./test/devcluster/...

.PHONY: rehearsal-check
rehearsal-check: ## shellcheck and offline test of the SQLOP-18 rehearsal tools (test/rehearsal; no cluster).
	cd test/rehearsal && shellcheck -S warning -x -P .:lib *.sh lib/*.sh hack/*.sh
	@! grep -n -E 'use-context|current-context' test/rehearsal/*.sh test/rehearsal/lib/*.sh || \
		{ echo "the rehearsal tools must not use or change the current context"; exit 1; }
	@# kubectl only through rh_k / rh_k_stream, or with the guarded kubeconfig and context on the same line.
	@! grep -n -E '(^|[^_a-zA-Z-])kubectl ' test/rehearsal/*.sh | grep -v -E '^[^:]+:[0-9]+: *#' | \
		grep -v -F -- '--kubeconfig "$$RH_KUBECONFIG" --context "$$RH_CONTEXT"' || \
		{ echo "rehearsal tools call kubectl only through rh_k/rh_k_stream (after the guard)"; exit 1; }
	python3 -c 'import ast, sys; [ast.parse(open(f).read(), f) for f in sys.argv[1:]]' \
		test/rehearsal/lib/analyze.py test/rehearsal/gen/synth.py test/rehearsal/gen/scale.py
	bash test/rehearsal/hack/test-offline.sh

##@ Deployment

ifndef ignore-not-found
  ignore-not-found = false
endif

.PHONY: install
install: manifests kustomize ## Install CRDs into the K8s cluster specified in ~/.kube/config.
	@out="$$( "$(KUSTOMIZE)" build config/crd 2>/dev/null || true )"; \
	if [ -n "$$out" ]; then echo "$$out" | "$(KUBECTL)" apply -f -; else echo "No CRDs to install; skipping."; fi

.PHONY: uninstall
uninstall: manifests kustomize ## Uninstall CRDs from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	@out="$$( "$(KUSTOMIZE)" build config/crd 2>/dev/null || true )"; \
	if [ -n "$$out" ]; then echo "$$out" | "$(KUBECTL)" delete --ignore-not-found=$(ignore-not-found) -f -; else echo "No CRDs to delete; skipping."; fi

.PHONY: deploy
deploy: manifests kustomize ## Deploy controller to the K8s cluster specified in ~/.kube/config.
	cd config/manager && "$(KUSTOMIZE)" edit set image controller=${IMG}
	"$(KUSTOMIZE)" build config/default | "$(KUBECTL)" apply -f -

.PHONY: undeploy
undeploy: kustomize ## Undeploy controller from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	"$(KUSTOMIZE)" build config/default | "$(KUBECTL)" delete --ignore-not-found=$(ignore-not-found) -f -

##@ Dependencies

## Location to install dependencies to
LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p "$(LOCALBIN)"

## Tool Binaries
KUBECTL ?= kubectl
KIND ?= kind
KUSTOMIZE ?= $(LOCALBIN)/kustomize
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
ENVTEST ?= $(LOCALBIN)/setup-envtest
GOLANGCI_LINT = $(LOCALBIN)/golangci-lint

## Tool Versions
KUSTOMIZE_VERSION ?= v5.8.1
CONTROLLER_TOOLS_VERSION ?= v0.20.1

#ENVTEST_VERSION is the version of controller-runtime release branch to fetch the envtest setup script (i.e. release-0.20)
ENVTEST_VERSION ?= $(shell v='$(call gomodver,sigs.k8s.io/controller-runtime)'; \
  [ -n "$$v" ] || { echo "Set ENVTEST_VERSION manually (controller-runtime replace has no tag)" >&2; exit 1; }; \
  printf '%s\n' "$$v" | sed -E 's/^v?([0-9]+)\.([0-9]+).*/release-\1.\2/')

#ENVTEST_K8S_VERSION is the version of Kubernetes to use for setting up ENVTEST binaries (i.e. 1.31)
ENVTEST_K8S_VERSION ?= $(shell v='$(call gomodver,k8s.io/api)'; \
  [ -n "$$v" ] || { echo "Set ENVTEST_K8S_VERSION manually (k8s.io/api replace has no tag)" >&2; exit 1; }; \
  printf '%s\n' "$$v" | sed -E 's/^v?[0-9]+\.([0-9]+).*/1.\1/')

GOLANGCI_LINT_VERSION ?= v2.8.0
.PHONY: kustomize
kustomize: $(KUSTOMIZE) ## Download kustomize locally if necessary.
$(KUSTOMIZE): $(LOCALBIN)
	$(call go-install-tool,$(KUSTOMIZE),sigs.k8s.io/kustomize/kustomize/v5,$(KUSTOMIZE_VERSION))

.PHONY: controller-gen
controller-gen: $(CONTROLLER_GEN) ## Download controller-gen locally if necessary.
$(CONTROLLER_GEN): $(LOCALBIN)
	$(call go-install-tool,$(CONTROLLER_GEN),sigs.k8s.io/controller-tools/cmd/controller-gen,$(CONTROLLER_TOOLS_VERSION))

.PHONY: setup-envtest
setup-envtest: envtest ## Download the binaries required for ENVTEST in the local bin directory.
	@echo "Setting up envtest binaries for Kubernetes version $(ENVTEST_K8S_VERSION)..."
	@"$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path || { \
		echo "Error: Failed to set up envtest binaries for version $(ENVTEST_K8S_VERSION)."; \
		exit 1; \
	}

.PHONY: envtest
envtest: $(ENVTEST) ## Download setup-envtest locally if necessary.
$(ENVTEST): $(LOCALBIN)
	$(call go-install-tool,$(ENVTEST),sigs.k8s.io/controller-runtime/tools/setup-envtest,$(ENVTEST_VERSION))

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT) ## Download golangci-lint locally if necessary.
$(GOLANGCI_LINT): $(LOCALBIN)
	$(call go-install-tool,$(GOLANGCI_LINT),github.com/golangci/golangci-lint/v2/cmd/golangci-lint,$(GOLANGCI_LINT_VERSION))
	@test -f .custom-gcl.yml && { \
		echo "Building custom golangci-lint with plugins..." && \
		$(GOLANGCI_LINT) custom --destination $(LOCALBIN) --name golangci-lint-custom && \
		mv -f $(LOCALBIN)/golangci-lint-custom $(GOLANGCI_LINT); \
	} || true

# go-install-tool will 'go install' any package with custom target and name of binary, if it doesn't exist
# $1 - target path with name of binary
# $2 - package url which can be installed
# $3 - specific version of package
define go-install-tool
@[ -f "$(1)-$(3)" ] && [ "$$(readlink -- "$(1)" 2>/dev/null)" = "$(1)-$(3)" ] || { \
set -e; \
package=$(2)@$(3) ;\
echo "Downloading $${package}" ;\
rm -f "$(1)" ;\
GOBIN="$(LOCALBIN)" go install $${package} ;\
mv "$(LOCALBIN)/$$(basename "$(1)")" "$(1)-$(3)" ;\
} ;\
ln -sf "$$(realpath "$(1)-$(3)")" "$(1)"
endef

define gomodver
$(shell go list -m -f '{{if .Replace}}{{.Replace.Version}}{{else}}{{.Version}}{{end}}' $(1) 2>/dev/null)
endef
