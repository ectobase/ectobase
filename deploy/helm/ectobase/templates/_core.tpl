{{/* The apiserver's mode (apiserver.mode), checked: central or cell. */}}
{{- define "ectobase.mode" -}}
{{- if hasKey .Values.apiserver "groups" -}}
{{- fail "apiserver.groups was replaced by apiserver.mode (central or cell)" -}}
{{- end -}}
{{- $m := .Values.apiserver.mode -}}
{{- if eq $m "pool" -}}
{{- fail "apiserver.mode pool was removed: a pool cluster runs a cell (apiserver.mode cell)" -}}
{{- end -}}
{{- if not (has $m (list "central" "cell")) -}}
{{- fail "apiserver.mode must be \"central\" or \"cell\"" -}}
{{- end -}}
{{- $m -}}
{{- end -}}

{{/* The API groups central serves and core's controllers (the controller
manager, the brokers) are granted in central, space-separated. */}}
{{- define "ectobase.apiGroups" -}}
compute storage networking runtime
{{- end -}}

{{/* The rules of core's controllers in central: its API groups (see
ectobase.apiGroups), leases, events and reading namespaces. No core binary
reads Secrets. */}}
{{- define "ectobase.controllerRules" -}}
- apiGroups: [{{ range $i, $g := include "ectobase.apiGroups" . | splitList " " }}{{ if $i }}, {{ end }}"{{ $g }}.ectobase.dev"{{ end }}]
  resources: ["*"]
  verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
- apiGroups: ["coordination.k8s.io"]
  resources: ["leases"]
  verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
- apiGroups: ["", "events.k8s.io"]
  resources: ["events"]
  verbs: ["create", "patch"]
- apiGroups: [""]
  resources: ["namespaces"]
  verbs: ["get", "list", "watch"]
{{- end -}}

{{/* A kubeconfig for the cluster the pod runs in, from its ServiceAccount. */}}
{{- define "ectobase.inClusterKubeconfig" -}}
apiVersion: v1
kind: Config
clusters:
  - name: in-cluster
    cluster:
      server: https://kubernetes.default.svc
      certificate-authority: /var/run/secrets/kubernetes.io/serviceaccount/ca.crt
users:
  - name: in-cluster
    user:
      tokenFile: /var/run/secrets/kubernetes.io/serviceaccount/token
contexts:
  - name: in-cluster
    context:
      cluster: in-cluster
      user: in-cluster
current-context: in-cluster
{{- end -}}

{{/* The Secret (ca.crt, tls.crt, tls.key) of etcd's serving certificate. */}}
{{- define "ectobase.etcdServerSecret" -}}
{{ .Values.etcd.tls.existingSecret | default (printf "%s-etcd-tls" .Release.Name) }}
{{- end -}}

{{/* The Secret (ca.crt, tls.crt, tls.key) of the apiserver's etcd client
certificate; empty: the apiserver dials etcd without TLS. */}}
{{- define "ectobase.etcdClientSecret" -}}
{{- if .Values.apiserver.etcdTLS.existingSecret -}}
{{ .Values.apiserver.etcdTLS.existingSecret }}
{{- else if .Values.etcd.enabled -}}
{{ printf "%s-etcd-client-tls" .Release.Name }}
{{- end -}}
{{- end -}}

{{/* The chart's etcd member's client URL. */}}
{{- define "ectobase.etcdURL" -}}
https://{{ .Release.Name }}-etcd-0.{{ .Release.Name }}-etcd.{{ .Release.Namespace }}.svc:2379
{{- end -}}

{{/* A controller's probes port and its liveness (/healthz) and readiness
(/readyz) probes, from its --health-probe-bind-address ("[host]:port"):
(list "ports"|"probes" $flags). Nothing when the address has no port. */}}
{{- define "ectobase.controllerProbes" -}}
{{- $addr := toString (get (index . 1) "health-probe-bind-address") -}}
{{- if contains ":" $addr -}}
{{- $port := splitList ":" $addr | last | int -}}
{{- if eq (index . 0) "ports" -}}
ports:
  - name: probes
    containerPort: {{ $port }}
{{- else -}}
livenessProbe:
  httpGet:
    path: /healthz
    port: probes
readinessProbe:
  httpGet:
    path: /readyz
    port: probes
{{- end -}}
{{- end -}}
{{- end -}}

{{/* ectobase.cellKubeconfig is the kubeconfig of a cell client whose
certificate is mounted at /etc/ectobase/cell. */}}
{{- define "ectobase.cellKubeconfig" -}}
apiVersion: v1
kind: Config
clusters:
  - name: cell
    cluster:
      server: {{ required "cell.server is required in cell mode" .Values.cell.server }}
      certificate-authority: /etc/ectobase/cell/ca.crt
users:
  - name: cell
    user:
      client-certificate: /etc/ectobase/cell/tls.crt
      client-key: /etc/ectobase/cell/tls.key
contexts:
  - name: cell
    context:
      cluster: cell
      user: cell
current-context: cell
{{- end -}}

{{/* ectobase.centralKubeconfig is a kubeconfig of central's kube-apiserver
at server, verified with the CA mounted at /etc/ectobase/central-ca, with
the token in tokenFile: (list server tokenFile). */}}
{{- define "ectobase.centralKubeconfig" -}}
apiVersion: v1
kind: Config
clusters:
  - name: central
    cluster:
      server: {{ index . 0 }}
      certificate-authority: /etc/ectobase/central-ca/ca.crt
users:
  - name: cell
    user:
      tokenFile: {{ index . 1 }}
contexts:
  - name: central
    context:
      cluster: central
      user: cell
current-context: central
{{- end -}}

{{/* ectobase.cellCA is the certificate (PEM) of the CA name of
cell.ca.names, or nothing before cert-manager has made it: (list $ name). */}}
{{- define "ectobase.cellCA" -}}
{{- $s := lookup "v1" "Secret" (index . 0).Release.Namespace (printf "ectobase-cell-ca-%s" (index . 1)) -}}
{{- if $s -}}{{ get ($s.data | default dict) "tls.crt" | b64dec | trim }}{{- end -}}
{{- end -}}

{{/* ectobase.cellCABundle is every CA of cell.ca.names, once there are several
and cert-manager has made them all; otherwise nothing, and ca.crt in each
certificate's Secret is the cell's one CA. */}}
{{- define "ectobase.cellCABundle" -}}
{{- if and .Values.certManager.enabled (gt (len .Values.cell.ca.names) 1) -}}
{{- $pems := list -}}
{{- range .Values.cell.ca.names -}}
{{- with include "ectobase.cellCA" (list $ .) -}}{{- $pems = append $pems . -}}{{- end -}}
{{- end -}}
{{- if eq (len $pems) (len .Values.cell.ca.names) -}}{{ join "\n" $pems }}{{- end -}}
{{- end -}}
{{- end -}}

{{/* ectobase.cellCertificate is the source of a volume with a certificate of
the cell (tls.crt, tls.key) and the cell's CAs (ca.crt): (list $ secret). */}}
{{- define "ectobase.cellCertificate" -}}
{{- $root := index . 0 -}}
{{- if include "ectobase.cellCABundle" $root -}}
projected:
  defaultMode: 0440
  sources:
    - secret:
        name: {{ index . 1 }}
        items:
          - {key: tls.crt, path: tls.crt}
          - {key: tls.key, path: tls.key}
    - configMap:
        name: ectobase-cell-ca
{{- else -}}
secret:
  secretName: {{ index . 1 }}
  defaultMode: 0440
{{- end -}}
{{- end -}}
