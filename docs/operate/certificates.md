---
title: "Certificates"
description: "Which certificates there are, who issues them, and how to rotate or take them back"
---

# Certificates

Every connection in ectobase uses TLS, and almost every part proves with a certificate who it is. If you
turned on `certManager.enabled` in central and in the cells, everything is issued and renewed by itself,
and you can go on with [the hosts](hosts.md). Read this page if you use a PKI of your own, to change a key,
to take a certificate back, or if a cell is not `Trusted`.

| Certificate | Issued by | Lives in | More |
|---|---|---|---|
| central's API server | a CA for this one certificate | central | [below](#the-apiservers-serving-certificate) |
| etcd, and the API server as its client | a CA that the chart makes | central, and each cell | [etcd](install.md#etcd) |
| everything inside a cell | the cell's CA | the cell | [the table](cell.md#certificates) |
| a provider, for all cells | the providers' CA | central | [below](#the-providers-ca) |
| central's API server, for the consoles in the cells | the providers' CA | central | [below](#centrals-certificate-for-consoles) |
| a cell, for central | central's Kubernetes | the cell | [the cell agent](central.md#the-cell-agent-and-its-credentials) |

## With a PKI of your own

Leave `certManager.enabled` off, and fill the Secrets before you install what needs them:

| For | Secret | Rules |
|---|---|---|
| central's API server | any `kubernetes.io/tls` Secret in the release's namespace, or none | set `apiserver.tls.existingSecret` and `apiserver.tls.caBundle`. With none the chart makes a certificate |
| each cell | those of [the table](cell.md#certificates), in the namespace of the cell's release | names and groups as in the table |
| the providers' CA | `ectobase-provider-ca-a` in `ectobase-providers` | its certificate as `tls.crt` ([below](#the-providers-ca)) |
| each provider | the one that its chart names, in `ectobase-providers` | `tls.crt`, `tls.key`, of the providers' CA |
| consoles, if you want them | `ectobase-central-console` in `ectobase-providers` | [below](#centrals-certificate-for-consoles) |

Replace each in time. Nothing restarts for a new certificate, except central's API server and etcd after a
[rotation](#rotating-the-generated-certificates).

`hack/cellpki` in the repository issues all certificates of a cell for tests, and shows the rules:
`go run ./hack/cellpki --out DIR --server URL --san IP --host NAME=IP,...`.

## The certificate of central's API server { #the-apiservers-serving-certificate }

The kube-apiserver of central's Kubernetes has to know the CA of this certificate. There are three ways:

| Way | Values |
|---|---|
| cert-manager issues it, and enters its CA into the APIServices | `certManager.enabled: true`. `apiserver.tls.existingSecret` cannot be set then |
| the chart makes a CA and a certificate once, and keeps them in the Secret `<release>-apiserver-tls` | none, this is the default |
| you bring your own | `apiserver.tls.existingSecret`, a `kubernetes.io/tls` Secret, and `apiserver.tls.caBundle`, its CA as base64 of the PEM |

## Rotating the generated certificates

What the chart makes itself is valid for ten years: etcd's certificates, in central and in each cell, and
that of central's API server if cert-manager does not issue it. Upgrades keep them. To replace them:

1. Delete the Secrets. etcd's two share a CA, so delete both or neither.

    ```sh
    kubectl -n ectobase-system delete secret ectobase-apiserver-tls   # not with cert-manager
    kubectl -n ectobase-system delete secret ectobase-etcd-tls ectobase-etcd-client-tls
    ```

2. Upgrade the release. That makes new ones.

    ```sh
    helm upgrade ectobase deploy/helm/ectobase -n ectobase-system --reuse-values
    ```

3. Restart what uses them. The API is away for a moment.

    ```sh
    kubectl -n ectobase-system rollout restart statefulset/ectobase-etcd deployment/ectobase-apiserver
    ```

## A certificate that the chart does not make

- **For an administrator of a cell**: [Become a cell admin](cell.md#become-a-cell-admin).
- **For monitoring or support**, who only read: the same `Certificate` with the group
  `ectobase:cell-viewers`, a name and a `secretName` of your choice, and no `duration`. cert-manager then
  renews it.
- **For a provider**: the provider's chart requests it [in central](#the-providers-ca).

!!! warning
    Whoever may create a `Certificate` in the namespace of a cell's release can become an administrator of
    the cell. Give that right to the cell's operators only.

## A new key for the cell's CA

A renewal keeps the key, and needs nothing from you. To change the key, give the cell a second CA first.
Each step is a change of the values and a `helm upgrade`:

| Step | `cell.ca` | What happens | Go on when |
|---|---|---|---|
| 1 | `names: [a, b]`, `signer: a` | cert-manager makes the second CA | the `Certificate` `ectobase-cell-ca-b` is Ready |
| 2 | the same, **upgrade again** | the chart writes both CAs into the ConfigMap `ectobase-cell-ca`. Every process of the cell restarts, and trusts both | all of them run, and every other cell and provider has both, mostly within a minute |
| 3 | `names: [a, b]`, `signer: b` | cert-manager issues every certificate anew, from b | every `Certificate` is Ready. Wait until the next day |
| 4 | `names: [b]`, `signer: b` | a is dropped, and every process restarts once more | delete the Secret `ectobase-cell-ca-a` |

The cell stays `Trusted` through all steps, and the providers take both CAs from the ComputeCell.

- **The chart refuses a step that comes too early.** Step 3 fails before the ConfigMap has both CAs, and
  until every connected cell has b. That is when `everywhere` in the ConfigMap `ectobase-central-trust` has
  reached the number that b has in its `cas.json`. Step 4 fails while a Secret of the chart still has a
  certificate of a.
- **Certificates that you requested yourself** are unknown to the chart. Give them the issuer
  `ectobase-cell-ca-b` before step 4.
- **Use `helm upgrade`.** The chart reads the cluster for all this, and the output of `helm template` never
  has the ConfigMap.

!!! danger "If the CA's key was stolen"
    Go to `names: [b]`, `signer: b` at once. The cell's processes do not reach the cell-apiserver until all
    have restarted with a certificate of b. The VMs run on.

## The providers' CA

A provider [serves every cell directly](providers.md#a-provider-that-serves-cells-directly), with one
certificate for all of them. It is of a CA in central, and each cell gets that CA by itself:

1. The controller manager puts it, with the CAs of all cells, into the ConfigMap `ectobase-trust` in
   `ectobase-cells`.
2. The agent of each cell copies that within ten seconds into the ConfigMap `ectobase-central-trust`,
   beside the cell-apiserver.
3. The kubelet shows it to the cell-apiserver, which takes 1 to 1.5 minutes. Nothing restarts.

So a new cell refuses every provider for up to two minutes after it has joined. Every cell does the same
with a provider of a new CA. A cell that does not reach central goes on with the copy it has.

**With cert-manager** in central (`certManager.enabled`) the chart makes the CA in `ectobase-providers`,
and the `Issuer` `ectobase-provider-ca`. The provider's chart then requests the certificate. If you run a
provider without its chart, request it yourself:

```yaml
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: ceph-a-cells
  namespace: ectobase-providers
spec:
  secretName: ceph-a-cells
  commonName: system:provider:volumepool/ceph-a   # or system:provider:<plugin>
  subject:
    organizations: ["ectobase:cell-providers"]
  usages: [digital signature, client auth]
  privateKey: {algorithm: ECDSA, size: 256, rotationPolicy: Always}
  revisionHistoryLimit: 2   # keeps the one before, to take it back
  issuerRef: {kind: Issuer, name: ectobase-provider-ca}
```

A name in a certificate has at most 64 characters, so that of a pool has at most 37.

**With a PKI of your own** put the CA's certificate as `tls.crt` into the Secret `ectobase-provider-ca-a` in
`ectobase-providers`, or `ectobase-provider-ca-<name>` for each of `providerCA.names`. The key can stay out.
The controller manager reads these Secrets. Of the others there, central's API server reads only
`ectobase-central-console`.

!!! warning
    Whoever may read the CA's Secret, or create a `Certificate` in `ectobase-providers`, can be any provider
    in every cell, and open every console. Give that to operators only, and to no provider.

## Central's certificate for consoles

Central's API server opens the [consoles](hosts.md#consoles) in the cells with a certificate of the providers' CA:
the Secret `ectobase-central-console` in `ectobase-providers`, with CN and O `ectobase:central-console` and client
authentication. A cell lets it open consoles and do nothing else. With cert-manager the chart requests it.

It is valid for one day, as a stolen one opens every console until it has expired, and cannot be taken back.
Only a [new CA](#a-new-key-for-the-providers-ca) ends it sooner. If it is not renewed in time, nobody opens a
console through central, and `ectoctl --context cell-a console web` still works for an administrator of the cell.

With a PKI of your own issue it for a short time too, and renew it in the Secret. Nothing restarts.

## Taking back a provider's certificate

Do this if a provider's key was stolen, or if the provider is gone for good. Its certificate is good in
every cell, so each cell has to refuse it:

1. **Keep the old certificate**, `tls.crt` of the provider's Secret. With cert-manager keep also each that
   the `CertificateRequest`s of its `Certificate` have in `status.certificate` and that has not expired.
2. **Make sure that no new one helps anybody else.**
    - A provider that goes on gets a new key: `cmctl renew <certificate> -n ectobase-providers`, or a new
      Secret with a PKI of your own. Wait ten minutes, until the provider uses it.
    - For a provider that is gone, delete the `Certificate` and then its Secret. Otherwise cert-manager
      issues the next one.
3. **Retire each certificate that you kept, in each cell**, as in
   [Retire a certificate](hosts.md#retire-a-certificate).
4. **If the key was stolen, restart the cell-apiserver** in each cell:
   `kubectl --context cell-a -n ectobase-system rollout restart deployment/ectobase-apiserver`. Otherwise a
   watch that was open goes on for as long as its holder asked for. It shows the grants of that provider,
   and those of a pool have the volumes' credentials.

A cell that you cannot reach admits the certificate until you have done step 3 there. If the key of the CA
was stolen, change [the CA](#a-new-key-for-the-providers-ca).

## A new key for the providers' CA

A renewal keeps the key, and needs nothing from you. To change the key, each step is a change of the values
of central's release and a `helm upgrade`:

| Step | `providerCA` | What happens | Go on when |
|---|---|---|---|
| 1 | `names: [a, b]`, `signer: a` | cert-manager makes the second CA, and every cell gets both | every cell has b |
| 2 | `names: [a, b]`, `signer: b` | new certificates are of b. Have all issued anew: `cmctl renew --all -n ectobase-providers` | every `Certificate` there is Ready |
| 3 | `names: [b]`, `signer: b` | every cell drops a | delete the Secret `ectobase-provider-ca-a` |

- **Step 2 fails** until each ComputeCell's `status.trustConfirmed` has reached the number that b came with.
  That waits for a cell that is cut off too, because a provider reaches it without central. A cell that is
  revoked, or `Retired` and empty, does not count.
- **Step 3 fails** while a Secret in `ectobase-providers` has a certificate of a.
- **With a PKI of your own** look at `trustConfirmed` yourself. The number is in `cas.json` of the ConfigMap
  `ectobase-trust`.

!!! danger "If the CA's key was stolen"
    Go to `names: [b]`, `signer: b` in two upgrades: first both names with signer a, then only b. A cell
    that is cut off admits certificates of a until it is back.

## When a cell is not Trusted { #trusted }

A cell takes no new Machine before its ComputeCell is `Trusted`: every connected cell has its CA, and it has
theirs. The cell agent publishes the cell's address and CAs (`status.endpoint`), central adds the CAs to a
bundle for all, and each cell confirms the bundle (`status.trustConfirmed`). That takes about a minute after
a cell has joined. The condition's message says what it waits for:

| Message | What to do |
|---|---|
| `cell-b has published no CA` | read the log of cell-b's agent: `cell.server` is not `https://<host>:<port>`, or the cell's CAs cannot be read |
| `waiting for cell-b to confirm trust bundle N`, in cell-b itself | read the log of cell-b's agent: it cannot read central's ConfigMap `ectobase-trust`, or the cell's `ectobase-central-trust` is missing |
| `waiting for cell-c to confirm trust bundle N` | the same in cell-c. Central waits for no cell that it takes for disconnected, that is revoked, or that is `Retired` and empty |

Neither a new cell nor one that changes its CA by the [steps above](#a-new-key-for-the-cells-ca) makes
another cell wait. A cell that was cut off is `Trusted` again when it has the CAs that came meanwhile. VMs
that run are not touched by any of this.

## Release statements

A storage backend that cannot end a client by itself, such as Ceph, moves a volume to another host only once
the host before let go of it. The host's volume plugin says so in a **release statement**, and signs it with
its certificate, `ectobase-volumeplugin-<host>` ([the table](cell.md#certificates)).

!!! danger "Give this key to the volume plugin alone"
    Whoever has it can say of any volume on that host that it is flushed and gone, so that two VMs write to
    one disk. Never mount it into the computelet, which only carries the statement.

**Whose statements count.** The backend takes a statement only from the cell to which its own record binds
the volume, by the CA that this cell has on its ComputeCell. A new CA counts at once. While a cell changes
its CA's key it publishes both. If a cell has no CA of its own there, or is revoked, none of its statements
counts: no volume on its hosts is released, and each move waits for a Fence.

**What a plugin remembers.** It keeps on its host what it staged since the host started. After a reboot it
begins empty, so a new host needs no step for it, and a volume from before a restart is never called clean.
If that state is lost while the host runs, it serves nothing until the host restarts
([A plugin that lost its state](volumes.md#a-plugin-that-lost-its-state)).

**In a live migration** the guest is paused while the target waits, so there is a limit. If the source's host
lets go of no volume of the VM for `--handover-deadline` of the volume provider (5 seconds), or says of one that
writes may be missing, the provider fences the source's epochs and then connects the target. The guest's
memory is dropped, and the VM starts from its volumes at the target. The target is never connected before
the source is released or fenced. A provider that restarts in that time starts the deadline again, so the
pause can take longer.

**In an offline move** no guest is paused, so the move waits for a source that says nothing
([A Machine that waits for its last host to let go](machines.md#a-machine-that-waits-for-its-last-host-to-let-go)).
If the source says that writes may be missing, its epoch is fenced as well, and the VM starts from its
volumes ([A host that is not sure of the last writes](machines.md#a-host-that-is-not-sure-of-the-last-writes)).
