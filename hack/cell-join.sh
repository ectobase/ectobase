#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/cell-join.sh [OPTIONS] CELL: lets a cell join central, for the first time or
# again. In central (KUBECONFIG and its current context, as an administrator) it makes
# a join token, valid for one hour, and prints the Secret ectobase-cell-central for the
# Kubernetes that the cell runs in:
#
#   hack/cell-join.sh cell-a | kubectl --context <cell's Kubernetes> apply -f -
#
# The ComputeCell has to exist. The Secret has central's address and CA, the name for
# the cell's certificate, and the token. The cell's broker gets its certificate with
# it, keeps it in the same Secret, and renews it by itself. To apply it again over an
# earlier one is how a cell joins again: its certificate and its registration stay
# until the broker has the new ones.
#
# Options:
#   --server URL        central's address as the cell reaches it (default: that of
#                       the current context)
#   --namespace NAME    the namespace of the cell's chart (default ectobase-system)
#   --approve-by-hand   the token alone gets no certificate: an administrator of
#                       central approves the request (kubectl certificate approve)
set -euo pipefail

usage() {
	echo "usage: $0 [--server URL] [--namespace NAME] [--approve-by-hand] CELL" >&2
	exit 2
}
server=
namespace=ectobase-system
by_hand=
cell=
while [ $# -gt 0 ]; do
	case $1 in
	--server) server=${2:?} && shift 2 ;;
	--namespace) namespace=${2:?} && shift 2 ;;
	--approve-by-hand) by_hand=1 && shift ;;
	-*) usage ;;
	*)
		[ -z "$cell" ] || usage
		cell=$1 && shift
		;;
	esac
done
[ -n "$cell" ] || usage

# context PATH: a field of the current context's cluster, files read into it.
context() { kubectl config view --raw --minify --flatten -o jsonpath="{.clusters[0].cluster.$1}"; }
server=${server:-$(context server)}
ca=$(context certificate-authority-data)
[ -n "$ca" ] || { echo "$0: the current context names no CA of central" >&2; exit 1; }

read -r uid number < <(kubectl get computecells.compute.ectobase.dev "$cell" \
	-o jsonpath='{.metadata.uid}{" "}{.spec.credentialGeneration}{"\n"}')
[ -n "$uid" ] || { echo "$0: central has no ComputeCell $cell" >&2; exit 1; }

random() { LC_ALL=C tr -dc a-z0-9 < <(head -c 4096 /dev/urandom) | head -c "$1"; }
id=$(random 6)
secret=$(random 16)
groups=system:bootstrappers:ectobase
[ -n "$by_hand" ] || groups=$groups,system:bootstrappers:ectobase:$cell
kubectl create -f - >&2 <<EOF
apiVersion: v1
kind: Secret
metadata:
  name: bootstrap-token-$id
  namespace: kube-system
type: bootstrap.kubernetes.io/token
stringData:
  description: "the join of cell $cell (cell-join.sh)"
  token-id: "$id"
  token-secret: "$secret"
  expiration: "$(date -u -d '+1 hour' +%Y-%m-%dT%H:%M:%SZ)"
  usage-bootstrap-authentication: "true"
  auth-extra-groups: "$groups"
EOF

encoded() { printf %s "$1" | base64 -w0; }
cat <<EOF
apiVersion: v1
kind: Secret
metadata:
  name: ectobase-cell-central
  namespace: $namespace
type: Opaque
data:
  server: $(encoded "$server")
  ca.crt: $ca
  user: $(encoded "ectobase:cell:$cell:$uid:${number:-0}")
  token: $(encoded "$id.$secret")
EOF
[ -z "$by_hand" ] || echo "$0: approve the request of the token $id: kubectl get csr; kubectl certificate approve <name>" >&2
