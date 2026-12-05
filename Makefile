GO ?= go
LOCALBIN := $(CURDIR)/bin
ENVTEST_K8S_VERSION ?= 1.33.0

.PHONY: all
all: build ## Build all packages (run `make generate` separately after changing API types)

.PHONY: generate
generate: ## Run code generation (deepcopy/conversion/defaults/openapi)
	./hack/update-codegen.sh

.PHONY: build
build: ## Build all packages
	$(GO) build ./...

.PHONY: fmt
fmt: ## Format sources
	$(GO) fmt ./...

.PHONY: vet
vet: ## Run go vet
	$(GO) vet ./...

.PHONY: lint
lint: ## Run golangci-lint
	golangci-lint run ./...

.PHONY: tidy
tidy: ## Tidy go modules
	$(GO) mod tidy

.PHONY: test
test: ## Run tests under envtest
	KUBEBUILDER_ASSETS="$$($(GO) run sigs.k8s.io/controller-runtime/tools/setup-envtest use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN) -p path)" \
	$(GO) test ./... $(testargs)
