#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/cell-retire-credential.sh CERT REASON: retires a host's or a provider's
# certificate in a cell (cell allocation and fencing design §4.20, T3), and
# returns once the retirement is complete:
#
#   1. creates the RevokedHostCredential named after CERT's fingerprint
#      ("sha256-" and the hex SHA-256 of its DER encoding), for the host or
#      the provider its CN names (system:hypervisor:<host>, system:provider:<name>),
#      with CERT's expiry as spec.notAfter;
#   2. reads its resourceVersion R;
#   3. polls every ready endpoint of the cell-apiserver Service until each
#      answers /readyz/fence?revision=R with OK: each replica has applied the
#      retirement, ended the host's open watches, and refuses CERT. A provider's
#      open watches go on until their connection ends.
#
# Only then may the Host be replaced or the machine decommissioned
# (docs/deployment.md, "Host incarnations and retiring a host's credential"). A
# provider's certificate is good in every cell, so run it once in each. Run it as a cell
# admin: KUBECONFIG names the cell-apiserver and an admin's credentials.
#
# Environment:
#   CELL_APISERVER_SERVICE  namespace/name of the cell-apiserver Service
#                           (default ectobase-system/ectobase-apiserver)
#   CELL_APISERVER_TLS_NAME the name its serving certificate carries, for
#                           the per-endpoint checks (default the Service's
#                           cluster DNS name)
#   TIMEOUT                 seconds to wait for completion (default 300)
set -euo pipefail

if [ $# -ne 2 ]; then
	echo "usage: $0 CERT REASON" >&2
	exit 2
fi
cert=$1
reason=$2
svc=${CELL_APISERVER_SERVICE:-ectobase-system/ectobase-apiserver}
ns=${svc%%/*}
name=${svc#*/}
tls_name=${CELL_APISERVER_TLS_NAME:-$name.$ns.svc}
timeout=${TIMEOUT:-300}

fingerprint="sha256-$(openssl x509 -in "$cert" -outform der | sha256sum | cut -d' ' -f1)"
cn=$(openssl x509 -in "$cert" -noout -subject -nameopt multiline | sed -n 's/^ *commonName *= *//p')
case $cn in
system:hypervisor:?*) field=host name_of=${cn#system:hypervisor:} ;;
system:provider:?*) field=provider name_of=${cn#system:provider:} ;;
*)
	echo "$cert is of no host and no provider (CN $cn)" >&2
	exit 1
	;;
esac
not_after=$(date -u -d "$(openssl x509 -in "$cert" -noout -enddate | cut -d= -f2)" +%Y-%m-%dT%H:%M:%SZ)
now=$(date -u +%Y-%m-%dT%H:%M:%SZ)

echo ">> retiring $fingerprint of the $field $name_of (expires $not_after)"
kubectl apply --server-side --field-manager=cell-retire-credential -f - <<EOF
apiVersion: runtime.ectobase.dev/v1alpha1
kind: RevokedHostCredential
metadata:
  name: $fingerprint
spec:
  $field: "$name_of"
  revokedAt: "$now"
  reason: "$reason"
  notAfter: "$not_after"
EOF
rev=$(kubectl get revokedhostcredential "$fingerprint" -o jsonpath='{.metadata.resourceVersion}')
echo ">> waiting for every ready cell-apiserver endpoint to apply revision $rev"

deadline=$((SECONDS + timeout))
while :; do
	pending=0
	endpoints=$(kubectl -n "$ns" get endpointslices -l kubernetes.io/service-name="$name" \
		-o jsonpath='{range .items[*]}{range .endpoints[?(@.conditions.ready==true)]}{.addresses[0]}{"\n"}{end}{end}')
	port=$(kubectl -n "$ns" get endpointslices -l kubernetes.io/service-name="$name" -o jsonpath='{.items[0].ports[0].port}')
	if [ -z "$endpoints" ]; then
		pending=1
	fi
	for ip in $endpoints; do
		server="https://$ip:$port"
		case $ip in *:*) server="https://[$ip]:$port" ;; esac
		if ! kubectl --server "$server" --tls-server-name "$tls_name" get --raw "/readyz/fence?revision=$rev" >/dev/null 2>&1; then
			pending=1
			echo "   $ip has not applied it yet"
		fi
	done
	if [ "$pending" -eq 0 ]; then
		echo ">> complete: every ready replica refuses $fingerprint"
		exit 0
	fi
	if [ "$SECONDS" -ge "$deadline" ]; then
		echo "the retirement is not complete after ${timeout}s: the certificate may still be admitted. Do not replace a Host yet" >&2
		exit 1
	fi
	sleep 2
done
