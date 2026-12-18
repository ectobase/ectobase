#!/usr/bin/env bash
set -o errexit
set -o nounset
set -o pipefail

THIS_PKG="github.com/ectobase/ectobase"

SCRIPT_DIR="$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )"
PROJECT_DIR="$SCRIPT_DIR/.."

go mod download k8s.io/code-generator
CODEGEN_PKG=$(go list -m -f '{{.Dir}}' k8s.io/code-generator)
# shellcheck disable=SC1091 # we trust kube_codegen.sh
source "${CODEGEN_PKG}/kube_codegen.sh"

# k8s.io/api/core/v1, and k8s.io/api/coordination/v1 (the cell's Leases, spec
# 2026-12-18 §3.3), are only ever used via --extra-pkgs below; they live in the
# (read-only) Go module cache, so openapi-gen must not try to write a
# zz_generated.model_name.go file into it.
KUBE_CODEGEN_READONLY_PKGS+=("k8s.io/api/core/v1")
KUBE_CODEGEN_READONLY_PKGS+=("k8s.io/api/coordination/v1")

# deepcopy + defaults + conversion for everything under ./api
kube::codegen::gen_helpers \
    --boilerplate "${SCRIPT_DIR}/boilerplate.go.txt" \
    "${PROJECT_DIR}/api"

# openapi; kube_codegen.sh self-provisions openapi-gen via `go install`
kube::codegen::gen_openapi \
    --output-dir "${PROJECT_DIR}/client-go/openapi" \
    --output-pkg "${THIS_PKG}/client-go/openapi" \
    --update-report \
    --report-filename "${PROJECT_DIR}/client-go/openapi/api_violations.report" \
    --output-model-name-file "zz_generated.model_name.go" \
    --boilerplate "${SCRIPT_DIR}/boilerplate.go.txt" \
    --extra-pkgs "k8s.io/api/core/v1" \
    --extra-pkgs "k8s.io/api/coordination/v1" \
    "${PROJECT_DIR}/api"

# typed clientset, listers, informers, and the applyconfigurations controllers
# use for server-side apply
kube::codegen::gen_client \
    --with-watch \
    --with-applyconfig \
    --applyconfig-name "applyconfigurations" \
    --clientset-name "clientset" \
    --listers-name "listers" \
    --informers-name "informers" \
    --output-dir "${PROJECT_DIR}/client-go" \
    --output-pkg "${THIS_PKG}/client-go" \
    --boilerplate "${SCRIPT_DIR}/boilerplate.go.txt" \
    "${PROJECT_DIR}/api"
