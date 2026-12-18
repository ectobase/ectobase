{{/* The apiserver's mode (apiserver.mode), checked: central or pool. The
binary also has --mode=cell, which this chart rejects on purpose: the guard
must stay until plan B's cell authentication rejections (cell-apiserver spec
§4.1) and its Host authorizer have merged: before them a cell accepts the
identity claims §4.1 rejects, and its hypervisors can reach nothing. */}}
{{- define "ectobase.mode" -}}
{{- if hasKey .Values.apiserver "groups" -}}
{{- fail "apiserver.groups was replaced by apiserver.mode (central or pool)" -}}
{{- end -}}
{{- $m := .Values.apiserver.mode -}}
{{- if not (has $m (list "central" "pool")) -}}
{{- fail "apiserver.mode must be \"central\" or \"pool\"" -}}
{{- end -}}
{{- $m -}}
{{- end -}}

{{/* The API groups the apiserver serves, space-separated. */}}
{{- define "ectobase.apiGroups" -}}
{{- if eq (include "ectobase.mode" .) "central" -}}
compute storage networking runtime
{{- else -}}
runtime
{{- end -}}
{{- end -}}

{{/* The API groups core's controllers (controller manager, brokers,
computelet) are granted in this cluster, space-separated: all four in central;
a pool cluster (apiserver.mode pool) leaves out networking, whose
NetworkAttachmentClasses only central serves. */}}
{{- define "ectobase.controllerGroups" -}}
{{- if eq (include "ectobase.mode" .) "pool" -}}
compute storage runtime
{{- else -}}
compute storage networking runtime
{{- end -}}
{{- end -}}

{{/* The rules of core's controllers, given the ectobase API groups (a list
of names without .ectobase.dev, see ectobase.controllerGroups): those
groups, leases, events and reading namespaces. No core binary reads
Secrets. */}}
{{- define "ectobase.controllerRules" -}}
- apiGroups: [{{ range $i, $g := . }}{{ if $i }}, {{ end }}"{{ $g }}.ectobase.dev"{{ end }}]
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
