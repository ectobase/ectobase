GO ?= go
LOCALBIN := $(CURDIR)/bin
ENVTEST_K8S_VERSION ?= 1.33.0

.PHONY: all
all: build ## Build all packages (run `make generate` separately after changing API types)

.PHONY: generate
generate: ## Run code generation (deepcopy/conversion/defaults/openapi, then ERI protos)
	./hack/update-codegen.sh
	buf generate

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
lint: ## Run buf lint and golangci-lint
	buf lint
	golangci-lint run ./...

.PHONY: proto-breaking
proto-breaking: ## Check the ERI protos for breaking changes against main
	buf breaking --against '.git#branch=main'

.PHONY: tidy
tidy: ## Tidy go modules
	$(GO) mod tidy

.PHONY: test
test: ## Run tests under envtest
	KUBEBUILDER_ASSETS="$$($(GO) run sigs.k8s.io/controller-runtime/tools/setup-envtest use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN) -p path)" \
	$(GO) test ./... $(testargs)
