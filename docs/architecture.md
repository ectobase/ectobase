# Ectobase cell architecture

This is the architecture of Ectobase's cell-based IaaS control plane:
VM-first cloud infrastructure behind a Kubernetes-compatible northbound
API, with autonomous compute cells. It is the design's source of truth.

It describes the target. What the cell PoC runs today, and its known
limitations, is in [The cell PoC](poc.md); the order in which the rest is
built is in the [roadmap](roadmap.md). Passages marked *current* or
*today* (Sections 4.2 and 6.1 in particular) describe the code as of
milestone M3, in December 2026; the [deployment guide](deployment.md)
describes what the chart runs now.

# Executive summary

**Each Ectobase installation has one logical central control plane and one or more compute cells.** Replicas provide high availability under the same authority. Cells can span separate failure domains and share providers where their capabilities permit it. Scheduling, ownership transfer and migration stay within the installation.

Ectobase is a standalone IaaS project. Keep its `Machine`, `Volume`, runtime grants and Ectobase Runtime Interface (ERI) as the foundation. **Make each compute cell own its host changes.** Today a cell places a delivered instance on a host, but central controllers still decide recovery and migration. A second API endpoint alone does not close that gap.

The central control plane owns tenant intent, quota, initial placement and which cell may run a Machine. The cell owns exact allocations, host choice and explicitly delegated moves within that assignment. Providers own network and storage semantics and enforce access. Hypervisors run the **computelet** without requiring Kubernetes worker membership.

**Direct cell placement.** `ComputeCell` is the unit of central compute placement, execution ownership and failure handling. Central selects a cell based on its advertised capabilities, available capacity, topology and policy. The cell independently selects a host and manages local resource allocation. Internal host groupings are implementation details of the cell unless explicitly exposed through a future capability contract. Storage and network providers retain independent identities, capabilities and failure domains.

**Keep networking independently installable.** An EVPN network, a routed prefix and a VPC port can have different schemas, lifetimes and authorization rules. The common contract covers how a Machine requests an interface, where a provider can realize it, how the host receives a device and how the provider proves that access has moved or ended.

The availability goal is that loss of management connectivity leaves running guests and established data paths intact. Recovery needs stronger evidence. A disconnected cell may move a guest only if its assignment permits the move and every required authority can prevent conflicting use. Otherwise it preserves existing work and reports the operation blocked.

## Reading the design

Section 4.2 traces the current controllers. Sections 6.1–6.2 map ERI and the network boundary. Section 7 defines target safety requirements and Section 10 gives the upgrade sequence. Unless explicitly marked current, deployment profiles, standalone serving, reservations, delegated authority and cross-cell guarantees are design targets.

The Modular IronCore proposal (an internal design note of November 2026) supplies the split between tenant intent, resolved runtime objects and provider APIs, plus replication through a broker. Ectobase has its own API groups, ERI services and release path. Its code takes precedence for implemented behavior. In particular it adds `Host`, separates network backend and node calls, and models migration through roles, conditions and epochs. The IronCore rollout plan and proposed IRI types are not dependencies.

| Concept in this design | Current Ectobase implementation | Target change |
|---|---|---|
| Central control plane | Aggregated API, controller manager and provider controllers. Its scheduler commits each instance to a cell by an immutable `spec.cellRef` | Keep stable public UIDs; the committed `cellRef` is the authoritative cell assignment (Section 7.3) |
| Cell | `ComputeCell` in central; cell-apiserver with the runtime API, broker, cell scheduler and host watch | Give it independent serving, durable allocation and a local lifecycle controller |
| Placement unit | `ComputeCell` advertises capacity by class and network profiles, and its labels are its topology (M1.5 removed `MachinePool`). `VolumePool` describes a storage backend | Central places on cells directly; a grouping of hosts inside a cell stays the cell's unless a capability contract exposes it. Storage reachability may span cells |
| VM, flavor, instance, hypervisor | `Machine`, `MachineClass`, `MachineInstance`, `Host` | Reuse these kinds. A host move creates a new execution attempt under the same Machine UID |
| Computelet | `ectobase-computelet` driving local ERI endpoints, with network and volume plugins found by their sockets | Add durable acceptance |
| Provider | Provider controller plus backend, host node agent where needed | Delegate narrowly scoped operations for existing grants |

# 1. Goals, constraints and non-goals

## Goals

- Running VMs and established data paths survive loss of upstream management connectivity.
- Scale by adding cells rather than expanding a single consensus group indefinitely.
- Support heterogeneous compute: CPU, memory, GPUs, NUMA, hugepages, SR-IOV and other PCI devices.
- Preserve Kubernetes-style declarative APIs, authentication, authorization and reconciliation for consumers.
- Guarantee exclusive resource allocation, particularly for physical devices and single-writer disks.
- Support existing gRPC abstractions for network and storage.
- Support small and large installations with one logical cell model and one computelet protocol.
- Support VM migration between cells, preserving stable public VM identity and coordinating ownership transfer. Support cold migration and cross-cell live migration for an explicitly eligible initial VM class (compatible hypervisors, migratable devices, shared storage/network); extend coverage only after validation.
- Enable independent upgrades, maintenance and failure recovery per cell.

## Non-goals

- Active-active execution of a single VM without a separate replication and fencing design.
- Federation, placement, migration or automatic disaster recovery across independent installations.
- A strongly consistent fleet-wide hardware inventory or unrestricted LIST/WATCH across independent stores.
- A full replacement for Kubernetes container orchestration or all hypervisor operations in the first phase.
- In-place migration or conversion between compact, consolidated and distributed control-plane installation profiles. This is separate from required VM mobility between cells.

## Assumptions requiring validation

- The target product is primarily long-lived VMs rather than Pods.
- Hypervisor hardware supports KVM and the chosen VMM; libvirt is a candidate, not a requirement.
- Storage/network plugins can preserve established data paths through management-plane outages.
- Cell boundaries follow operational and infrastructure failure domains. A cell need not correspond one-to-one with an availability zone.
- Initial sizing figures in this proposal are planning hypotheses, not verified platform limits or SLOs.

# 2. Architectural alternatives

| Dimension | A: Broker to Kubernetes compute clusters | B: Central API + direct computelets | C: Autonomous compute cells |
|---|---|---|---|
| Time to production | Faster with mature ecosystem | Custom runtime and scheduling | More initial platform work |
| Failure isolation | Cluster-level | Host runtime only; central management | Cell-level, with independent execution |
| Scale | More clusters | Central connection and write load grows | Add independent cells |
| VM semantics | Backend dependent; may inherit Pod lifecycle | Native | Native |
| Local HA | Possible with local operators | Limited without additional coordinator | Delegated within cell |
| Operational burden | Many Kubernetes clusters | Custom agent and fleet scheduler | Custom distributed control plane |
| Device allocation | Existing K8s mechanisms, integration required | Custom | Local topology-aware allocation |

```mermaid
flowchart TB
  a["A · Broker API"]:::central
  b["B · Direct API"]:::central
  c["C · Central API"]:::central
  a1["K8s compute<br/>clusters A / B"]:::cell
  b1["Central scheduler"]:::central
  c1["Autonomous<br/>cells A / B"]:::cell
  av["kubelet + VM backend"]:::host
  bv["Computelets"]:::host
  cv["Computelets"]:::host
  a --> a1
  a1 --> av
  b --> b1
  b1 --> bv
  c --> c1
  c1 --> cv
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 1. Three architectural alternatives. C partitions scheduling and execution into autonomous cells.*

**Decision:** choose C as the logical target architecture. Deploy it compactly for small installations, or physically distribute it for stronger failure isolation. A remains a useful first backend if using Kubernetes/KubeVirt accelerates delivery. Do not equate removing kubelet with eliminating the central blast radius: option B retains a centralized control dependency and lacks cell-level autonomy.

Kubernetes may still run management services and cell controllers on independent management infrastructure; it need not run on the hypervisors themselves.

# 3. Logical topology

```mermaid
flowchart TB
  client["Tenants · operators"]:::neutral
  r["Central Kubernetes management cluster<br/>kube-apiserver → core etcd"]:::central
  api["iaas-apiserver<br/>Central scheduler and controllers"]:::central
  db["Dedicated IaaS etcd"]:::neutral
  a["Cell A · cell-apiserver<br/>Scheduler · controllers · local DB"]:::cell
  b["Cell B · cell-apiserver<br/>Scheduler · controllers · local DB"]:::cell
  ah["Computelets<br/>Hypervisors + VMs"]:::host
  bh["Computelets<br/>Hypervisors + VMs"]:::host
  fabric["Independent network / storage data paths"]:::neutral
  client -->|"public API"| r
  r -->|"aggregation"| api
  api --> db
  api -->|"assign / report"| a
  api -->|"assign / report"| b
  a -->|"scoped API"| ah
  b -->|"scoped API"| bh
  ah --> fabric
  bh --> fabric
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 2. Logical architecture in the distributed deployment. Upstream management traffic is separate from network and storage data paths.*

Arrows are logical interfaces, not required bidirectional transport connections. Host agents initiate authenticated, scoped sessions to their owning cell. Cells publish summaries upstream. Each cell has its own logical durable state and deployment ownership. The distributed profile shown here also has an independent physical store and management availability boundary; the compact and consolidated profiles may share these physical dependencies.

## Central management

The central control plane owns tenant and organization records, the product catalog, policy, quotas, public resource intent and placement across cells. It integrates with the installation’s identity provider. A Kubernetes management cluster hosts the aggregated IaaS API and controllers. The installer provisions the dedicated IaaS etcd. Aggregation and delegated authorization can depend on the management kube-apiserver, so computelets connect to their cell API.

### Cell registration and trust

The broker verifies the configured central endpoint against its trusted CA. The installer designates a central `ComputeCell` for each cell. The cell persists the designated ComputeCell name and UID in a local `CellIdentity`. Central registration records the local object’s UID by compare-and-swap, for the cell whose certificate names the ComputeCell’s UID. The broker verifies both directions before synchronizing. A name match alone cannot authorize adoption after recreation. A mismatch blocks synchronization and new authority grants pending operator resolution.

This registration needs no parent identity object. A snapshot can preserve all the recorded UIDs. Before restoring execution authority after a rollback or clone, operators must exclude competing writers and reconcile assignments with surviving cells and providers.

## Compute cell

A cell-apiserver, cell-scheduler and cell-controller-manager with a scoped durable allocation store, assignment reconciler, host registry, operation journal, migration controller, HA recovery controller, host health controller and fencing integration. A cell can use Kubernetes internally for management processes or run directly as services. Local reconciliation must remain safe when the central API is unreachable. New execution requires fresh authority until explicit offline delegation is available. Continued cell coordination during a central infrastructure outage additionally requires independently available cell services, store and dependencies; co-located installations do not promise that property.

An initial cell size of 100–500 hypervisors is a hypothesis; use failure-domain constraints, measured provisioning rate, reservation latency, recovery time and capacity fragmentation to determine actual limits. A large availability zone may contain many cells. Design cell boundaries around shared storage accessibility, network reachability, compatible hardware, independent fencing and failure detection, reserved recovery capacity and independent management availability, not around an arbitrary host count.

## Hypervisor appliance

Minimal, preferably immutable Linux with KVM and Cloud Hypervisor or another compatible VMM, computelet, gRPC plugins, telemetry, secured remote maintenance and image-based upgrades with rollback. QEMU processes and established devices/network/volume state must survive computelet restart. Persist accepted assignments and an operation journal locally; recover by inspecting actual runtime state rather than recreating domains.

## 3.1. Deployment profiles: logical cells at every scale

**Decision:** every installation has at least one logical compute cell; every computelet attaches to a cell API, not directly to the central public Machine API. Physical co-location is an installation choice, not a second orchestration architecture. Maintain one assignment model, placement protocol, resource ownership scheme, plugin contracts and computelet implementation. Profiles are independent installation choices. In-place conversion between profiles is not a requirement; migrating a VM between eligible cells is a separate, required workload capability (Section 7.7).

```mermaid
flowchart TB
  a["COMPACT<br/>One management cluster"]:::central
  b["CONSOLIDATED<br/>One management cluster"]:::central
  c["DISTRIBUTED<br/>Central management"]:::central
  a1["Default cell<br/>Shared IaaS etcd"]:::cell
  b1["Cells A + B<br/>Scoped stores"]:::cell
  c1["Cells A + B<br/>Independent stores"]:::cell
  ah["Computelets"]:::host
  bh["Computelets"]:::host
  ch1["Computelets"]:::host
  a -->|"co-located"| a1
  b -->|"co-located"| b1
  c -->|"independent"| c1
  a1 --> ah
  b1 --> bh
  c1 --> ch1
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 3. Deployment profiles share one logical cell model. Compact and consolidated profiles trade physical isolation for operational simplicity; moving between profiles is not required.*

| Property | Compact | Consolidated multi-cell | Distributed |
|---|---|---|---|
| Management infrastructure | One Kubernetes cluster | One Kubernetes cluster | Independent cell services / management environments |
| Cells | One default logical cell | Multiple logical cells | Multiple independently operated cells |
| Cell storage | Shared IaaS etcd, scoped keyspace; dedicated optional | Scoped stores or dedicated DBs | Independent HA allocation DB per cell |
| Operational burden | Low | Medium | Higher |
| Cell-service failure isolation | Limited; process-level separation possible | Partial; separate services share common dependencies | Strong when dependencies are genuinely independent |
| Existing VMs survive total central outage | Yes, if runtime and data paths remain healthy | Same | Same |
| Cell-local HA/migration during total central outage | No if embedded controller or store is down | No for affected co-located cells | Yes, subject to healthy local services, policy and dependencies |
| Cross-cell VM migration | Not applicable with only one cell | Coordinated between cells | Coordinated between cells |

### Compact profile

Use one management Kubernetes cluster containing the IaaS extension API and a default cell service. Enable local scheduling, device allocation, HA/migration controllers and capacity reporting even if there is only one cell. The computelet uses the same scoped cell endpoint as in a distributed deployment. The public Kubernetes API aggregation layer is not the host assignment transport.

Keep central and cell components as separate deployable binaries or service deployments, installed with one chart or equivalent installation bundle. This is preferred to a modular monolith, though separate logical interfaces may also run in a common process for non-production development. Separate processes support independent health checks, resource limits and upgrades, but not independent infrastructure availability.

```yaml
# Proposed resource, not served today
apiVersion: compute.ectobase.dev/v1alpha1
kind: ComputeCell
metadata:
  name: default
spec:
  deployment:
    mode: Embedded
  availabilityZone: az-1
  scheduling:
    enabled: true
```

Example bootstrap configuration shared by every profile:

```yaml
hostID: hv-001
cell:
  id: default
  endpoint: https://cell.compute.internal:8443
runtime:
  driver: libvirt
plugins:
  network: unix:///run/network-plugin.sock
  storage: unix:///run/storage-plugin.sock
  devices: unix:///run/device-plugin.sock
```

The example is illustrative, not a finalized API schema. A host in a distributed installation uses a different cell identity and endpoint, not a different programming model. Production enrollment must authenticate the host, bind it to exactly one authorized cell and establish scoped credentials.

### Consolidated profile

Deploy multiple logical cell controllers in the central management cluster with independent hosts and allocation ownership. Separate namespaces, credentials, controller leaders, resource limits, rate limits and data keyspaces or databases. This enables independent placement, workload movement between cells and local maintenance without duplicating full management clusters. It does not isolate a total Kubernetes cluster failure, shared-store quorum failure, shared network outage or shared operational error.

### Distributed profile

Deploy cell services and durable allocation state separately from central management, with independent fencing, network/storage control availability and sufficient compatible reserve. This profile is required for the proposed 24-hour offline cell HA/migration acceptance target, whereas compact/consolidated profiles explicitly promise runtime continuity rather than guaranteed local coordination during a complete shared management outage. Separately deployable services alone do not prove physical isolation; validate the real dependency graph.

### Profile selection

| Example installation | Illustrative hosts | Starting profile |
|---|---:|---|
| Lab/development | 1–3 | Compact (non-HA acceptable) |
| Small private cloud | 3–20 | Compact |
| Enterprise installation | 20–100 | Compact or consolidated |
| Multi-site installation | 100–500 | Consolidated or distributed |
| Large provider | 500+ | Distributed |

Ranges are overlapping heuristics, not limits. Availability objectives and real infrastructure failure domains outrank host count. A five-host environment with stringent availability may need an independent cell; a larger installation may accept co-location. A single physical host cannot provide recoverability to a second host without an eligible destination.

### Storage configuration and isolation

In compact mode, central and cell stores may use separate scoped keyspaces (for example /central/ and /cells/default/) within the dedicated IaaS etcd, rather than requiring another database cluster. Maintain separate credentials, ownership, retention and resource accounting where possible. If using a shared PostgreSQL service, use isolated databases/schemas and scoped roles as appropriate; it remains a common infrastructure failure domain.

The cell storage contract must support atomic local resource reservation, optimistic concurrency/ownership checking, durable operation journaling and safe leadership. Central storage and cell storage must not rely on an atomic cross-authority transaction simply because they happen to share the same backend. Use the same idempotent reservation/commit protocol and explicit consistency boundaries across all profiles. Quorum or capacity loss in a shared store freezes affected cell allocation while committed VMs keep executing. Running workloads and attachments are not subject to database heartbeat expiry.

### Installation versus VM mobility

The installation selects its deployment profile; no in-place profile transition, cell-controller relocation tool or cell database conversion workflow is required. This does not limit customer workload migration. In consolidated and distributed multi-cell installations, the central coordinator must support VM movement between compatible cells using the same stable public VM UID, explicit cell ownership transfer, destination reservations, network/storage handoff, and failure-safe migration protocol defined in Section 7.6. A single-cell installation supports local VM movement and recovery; cross-cell migration requires another eligible cell.

# 4. State ownership and storage

```mermaid
flowchart TB
  r["Central IaaS API"]:::central
  rd["IaaS etcd<br/>VM specs · quotas · owner cell"]:::neutral
  c["Cell API"]:::cell
  cd["Cell DB<br/>Host/device inventory · allocations<br/>Migration / recovery journal"]:::neutral
  h["Computelet"]:::host
  hd["Host-local durable state<br/>Assignments · runtime identity"]:::neutral
  t["Telemetry pipeline<br/>Metrics · logs"]:::neutral
  r --> rd
  r -->|"intent / lifecycle event"| c
  c --> cd
  c -->|"assign / observe"| h
  h --> hd
  h -->|"metrics"| t
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 4. State ownership: keep customer intent upstream, execution and reservation state local, telemetry outside etcd.*

A resource has one authoritative owner for each category of state. Copies are projections with explicit freshness and generation metadata, not competing sources of truth.

### Who decides

**Central decides what should exist. Cells decide how to execute what they have been delegated. Providers decide when resources can safely be reused.**

Central owns desired state. A cell may continue executing its last accepted assignments while central is unavailable. Once communication with an authoritative central is restored, the cell converges to central's desired state, and executions without a valid assignment are retired. Persistent data without a known owner is retained for explicit administrative resolution. Resource identities (an address, a host reservation, write access) are reused only after confirmed release or effective exclusion.

| Situation | Decision |
|---|---|
| Central unreachable | Preserve the existing execution |
| Central reachable, assignment valid | Continue |
| Central reachable, assignment absent or superseded | Retire the execution |
| Central restored with older data and deliberately activated | Follow the restored desired state |

Deciding to terminate a VM and confirming that its resources are safe to reuse are two steps. The first is central's; the second is the provider's, on evidence of the teardown or an exclusion at the backend.

**Which addresses are a lost host's.** Backends may exclude a lost host by its addresses, and only its cell states them. An operator therefore gives each `ComputeCell` its `hostRanges`, fixed at creation and overlapping no other cell's. Central's Fence names the addresses in the ranges of the cell that states them, less those another of its hosts that is not lost has too; what any other cell states plays no part. A range proves that an address is in the cell's administrative domain, not that the cell disclosed every address through which an old writer reaches storage. So filtered addresses alone are no exclusion: the Fence of a lost host requires one (`hostExclusionRequired`), and if the backend cannot establish it, the recovery waits until an operator confirms on that Fence that the host cannot write any more.

| State | Authoritative store | Central projection |
|---|---|---|
| Organizations, tenants, policy and quota | Central control plane | Authoritative records |
| VM spec, stable identity, desired generation | Central IaaS etcd | Native public object |
| VM-to-cell mapping, cell ownership epoch and placement decision | Central IaaS etcd | Native status/routing record |
| Machine-to-host mapping, host ownership epoch, reservations, topology, migration & recovery journal | Cell DB | Minimal status where necessary |
| Runtime state | Computelet / hypervisor; observed by cell | Lifecycle transitions only |
| Physical GPU, NUMA, PCI inventory | Cell DB | Aggregated scheduling hints |
| Port/IP and volume ownership | Network/storage authority | Reference and attachment state |
| Dynamic cell capacity | Cell inventory/allocator | Rebuildable placement cache |
| Metrics and operational logs | Telemetry/log pipeline | Read-only query if needed |

Recommended initial cell storage: etcd through standard Kubernetes API storage machinery, shared with the central IaaS store only in the compact/consolidated profiles where accepted. An HA PostgreSQL-backed allocation service may be considered later for relational inventory and transactional allocation if justified by benchmarks. It is not a drop-in replacement for Kubernetes LIST/WATCH storage semantics: any alternative must preserve the authoritative reservation, revision, concurrency and recovery contracts. SQLite or equivalent durable transactional storage is appropriate for host-local assignments. These are implementation options, not mandatory products. An HA cell DB needs local backups and tested restore procedures.

## 4.1. Two API servers and a Kubernetes-style cell control plane

The [Kubernetes aggregation layer](https://kubernetes.io/docs/concepts/extend-kubernetes/api-extension/apiserver-aggregation/) proxies registered API paths through kube-apiserver. Serving only the runtime group behind that proxy still depends on the pool cluster’s Kubernetes control plane.

**Decision:** use the Kubernetes generic API server machinery (k8s.io/apiserver) for both the central aggregated iaas-apiserver and a standalone cell-apiserver. The cell server is a purpose-built API for virtual machine execution, and does not require the primary kube-apiserver for routing or online authorization. Independent cell authentication, authorization, trust roots and endpoints must remain available when central management is not. Both can run as containers on Kubernetes management infrastructure, or as independently managed services. The same binary/API contracts are used in each deployment profile.

Keep API serving and reconciliation logically separate, even where physically co-located. The API server persists resources, validates requests, applies admission and authorization, and provides resourceVersion, optimistic concurrency, status subresources, LIST/WATCH and consistent pagination. Controllers implement lifecycle logic as clients of the API, not as synchronous request handlers for long-running work.

```mermaid
flowchart TB
  ka["Kubernetes<br/>kube-apiserver"]:::central
  ca["Compute cell<br/>cell-apiserver"]:::cell
  kc["kube-scheduler<br/>kube-controller-manager"]:::central
  cc["cell-scheduler<br/>cell-controller-manager"]:::cell
  kl["kubelet<br/>Pod reconciliation"]:::central
  cl["computelet<br/>Instance reconciliation"]:::cell
  kp["CRI · CNI · CSI"]:::neutral
  cp["Runtime · Network · Storage · Device"]:::neutral
  kw["Containers"]:::host
  cw["Virtual machines"]:::host
  kc -->|"client"| ka
  cc -->|"client"| ca
  ka -->|"LIST/WATCH"| kl
  ca -->|"LIST/WATCH"| cl
  kl --> kp
  cl --> cp
  kp --> kw
  cp --> cw
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 5. Kubernetes-inspired component mapping. Schedulers and controllers, as well as node agents, are API clients.*

| Kubernetes concept | Cell equivalent |
|---|---|
| kube-apiserver | cell-apiserver |
| kube-scheduler | cell-scheduler |
| kube-controller-manager | cell-controller-manager |
| kubelet | computelet |
| Node | Host |
| Pod / PodSpec | MachineInstance / MachineInstanceSpec |
| Node Lease | Scoped Host Lease |
| CRI | Virtualization runtime interface |
| CNI / CSI | Existing network / storage gRPC plugins |
| Device plugins / DRA | Device inventory, claims and preparation |

Keep the current groups in Section 4.2. Central already registers cells and commits each instance to one (Section 7.3); add quotas and cross-cell migrations. Add local reservations, device claims, migration and recovery records in the cell. Host binding requires a committed allocation in the target design.

```mermaid
flowchart TB
  r["iaas-apiserver<br/>Machines · Classes · Cells<br/>Quotas · CrossCellMigrations"]:::central
  rc["Central controllers<br/>Cell assignment (instance cellRef)"]:::central
  c["cell-apiserver<br/>MachineInstances · Hosts · Leases<br/>Claims · Reservations · Migrations"]:::cell
  cc["Cell scheduler / controllers"]:::cell
  h1["Computelet hv-01"]:::host
  h2["Computelet hv-02"]:::host
  rc -->|"client"| r
  rc -->|"cell client"| c
  cc -->|"client"| c
  c -->|"host-scoped watch"| h1
  c -->|"host-scoped watch"| h2
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 6. Northbound customer API and standalone execution API have separate resource models and authorization scopes.*

Use familiar Kubernetes API conventions and client-go informers/work queues, but do not assume generic Kubernetes resources provide multi-object atomic allocations. Serialize the cell allocator's conflicting reservations or use an explicit transactional allocation record/authority, with durable idempotency and reconciliation of projections. If a custom cell storage layer uses multiple keys in one transaction, it must still expose correct API revisions and watchers. No host may self-schedule or create its own claims.

## 4.2. Current Ectobase resource lifecycle

This section describes the code as of M4 (December 2026). Central places directly on a `ComputeCell` (M1.5): there is no `MachinePool`, and instances and grants carry `spec.cellRef` (name and UID). Each cell runs a standalone cell-apiserver with the runtime group, its own etcd, a broker, a cell scheduler and a cell controller manager; hypervisors run the computelet against it. Central reaches no cell, and a cell reaches central only through its broker, authenticated with the cell's certificate (`ectobase:cell:<cell>:<UID>:<number>`), which the broker keeps and renews.

The [deployment chart](deployment.md) serves all groups centrally through Kubernetes aggregation, and `runtime` in a cell through the standalone cell-apiserver. The chart defaults to single-member etcd. Keep the following writer boundaries.

| API at `v1alpha1` | Objects and responsibility |
|---|---|
| [compute.ectobase.dev](../api/compute/v1alpha1) | Tenant `Machine` selects a `MachineClass` and optionally restricts cells (`cellSelector`). The class sets resources and migration modes. An operator registers each `ComputeCell` (lifecycle, revocation, labels as its topology). Its broker writes the cell's registration, health, host incarnations, capacity per class and network profiles, and renews the cell's heartbeat Lease; central writes `Lost`, the other central conditions and `status.providers` |
| [storage.ectobase.dev](../api/storage/v1alpha1) | `Volume` selects a `VolumeClass`. Volume scheduler places it on a `VolumePool`. The volume provider, by its registered identity, reports reachability, capacity, handle and provisioning progress. The instance controller writes which Machine has the Volume (`status.holder`), one at a time, and counts its epochs |
| [networking.ectobase.dev](../api/networking/v1alpha1) | An operator registers a network provider as a `NetworkPlugin`, whose capabilities and `Ready` the provider writes, and offers it to Machines through a `NetworkAttachmentClass` (Section 6.2) |
| [runtime.ectobase.dev](../api/runtime/v1alpha1) centrally | The instance controller expands a Machine at its epoch into a `MachineInstance` and its `NetworkAttachment` and `VolumeAttachment` grants. The central scheduler commits the instance to a cell (`spec.cellRef`, set once), and its grants follow (admission `GrantAssignment`). The lifecycle controller coordinates `Fence`, recovery, migration and every epoch advance. Providers report grant and enforcement status under their registered identity (admission `ProviderWrites`). Central serves no `Host`, `HostAllocation`, `CellIdentity` or `CellConfiguration` |
| Same runtime group in the cell | The broker delivers copies of the cell's assignments with their grants, and of the places it holds for a move. The cell takes nothing else from it: whatever runs there, the cell made itself. The cell controller manager makes the executions of an assignment, their grants and their Fences. The computelet registers its `Host`. The cell scheduler binds `spec.hostRef` against a reservation in the host's `HostAllocation`. The computelet reports execution and network binding. Host Leases drive local loss detection. No Machine exists in a cell |
| Provider API groups | Each provider serves and reconciles its own resources. Only the provider interprets its object references and parameters |

### Cell assignment and authority

Section 7.3 states the assignment contract. In the code, each concern has its own record, and none implies another:

| Concern | Record | Writer |
|---|---|---|
| Desired configuration | `Machine.spec` | Tenant |
| Epoch | `Machine.status.epoch` | Instance controller (first), then the central lifecycle controller |
| Cell assignment | `MachineInstance.spec.cellRef` (name and UID), set once | Central scheduler |
| Role | `MachineInstance.spec.role` (in central `Assignment` and, for the place that a Machine moves to, `Reservation`; in the cell `Execution` and `MigrationTarget`) | Central's instance controller; the cell's lifecycle controller |
| Host binding | `spec.hostRef` of the execution; `status.hostBinding`, with a revision, on its grants. Both are in the cell alone | Cell scheduler; the cell's lifecycle controller records it on the grants |
| Host authorization | `VolumeAttachment.status.authorization` on the execution's grant, for one revision of the host binding | Volume provider |
| Host capacity | `HostAllocation` in the cell | The cell scheduler's reservations and the host's reports, under the cell-apiserver's admission |
| Storage and network access | Grants (`VolumeAttachment`, `NetworkAttachment`), provider state and Fences | Providers |

Central enforces the assignment at three layers: validation (a `cellRef` is set once and never changes, for anyone; a grant's instance is immutable), admission (a grant is assigned only to its instance's committed cell; a cell principal creates nothing and writes only the fields it reflects) and the storage boundary (a cell principal reaches an instance or grant only while its `spec.cellRef` names that cell by name and UID, and a grant's own instance is on the same cell). A move is a new instance at the next epoch, never an edit. A cell recreated under a name is another cell and inherits nothing. The assignment itself never runs: the cell makes an execution of it at one of its epochs, the cell scheduler binds that, and the computelet activates it only with every grant copy Ready at that epoch.

### Delivery boundary

The broker is the only path between a cell and central. Delivery (central to cell) and reflection (cell to central) are separate functions in [replicate.go](../internal/broker/replicate.go) and [reflect.go](../internal/broker/reflect.go), [health.go](../internal/broker/health.go) and [capacity.go](../internal/broker/capacity.go). The instance reconciler runs both for one instance in one pass, because `Delivered` and the reflected status are written in one apply. Central's storage boundary and `CellPrincipalWrites` admission hold a cell to this table whatever its broker sends.

| Resource | Central → cell | Cell → central |
|---|---|---|
| Machine | None. The instance carries its identity (`spec.machineRef`, the machine-uid label) | None |
| MachineInstance, an assignment | The committed assignment's spec and its delegation's phase, with its central UID as a label; read only to the cell | Which execution runs (its epoch and host), its state, the cell's part in a live move to another cell, that the cell gave the Machine back for want of room, the host's facts (capabilities, migration group, drain, storage addresses), and the conditions `Delivered`, `HostScheduled`, `Ready`, `LocalEpochsAvailable`, `LocalRecovery`, `VolumesAuthorized` and `MigrationRequested` (`NoPlaceInCell`) |
| MachineInstance, a place held for a move | The committed instance's spec without `hostRef` | The host that holds the place, its facts, and the conditions `Delivered`, `HostScheduled`, `Ready` and `RecoveryRequested`: whether its host is lost |
| VolumeAttachment | The assignment's grant: its spec, phase and connection context, which holds no credential | The broker's finalizer, which holds the grant while the cell has its copy, and nothing of its status. Which host has the volume, its credential and what the hosts said when they let go of it stay in the cell, on the executions' grants. A volume failure shows as the instance's `Ready` reason |
| NetworkAttachment | The assignment's grant without `backendRef` and `parameters`, its phase and context | The broker's finalizer, and nothing of its status |
| ComputeCell | Its own object only, by name: its UID and registration. Lifecycle, revocation and loss reach the cell as central's refusals and as annotations on its heartbeat Lease | Registration (once), health (host counts, each report the next of its sequence), host incarnations and addresses, capacity per class and network profiles, cell-owned conditions |
| MachineClass | Read | None |
| Host | No central object | Summaries only: the ComputeCell's hosts and counts, an instance's host facts |
| HostAllocation | Cell-local | Aggregate capacity per class. A quarantined record counts its host quarantined and unschedulable |
| Journal | Cell-local (the computelet's operation journal in its Host inventory and Lease) | Its effect only: a host whose record the journal quarantines leaves the capacity and the schedulable count |
| Provider readiness | The `HostProviderStatus` reports central made for the cell's hosts, read only | None. Providers report to central under their own identity; the machine runtime's reports stay in the cell |
| Heartbeat Lease (`ectobase-cells/cell-<cell>`) | Loss marker | Renewal: its holder, time and duration, and nothing else of it |

### One boot, from intent to forwarding

This example uses an existing boot Volume, MachineClass and EVPN Network in the appropriate scopes. An image import belongs on the Volume. The first disk is the boot disk and cannot be replaced or reordered in place.

```yaml
apiVersion: compute.ectobase.dev/v1alpha1
kind: Machine
metadata: {namespace: tenant, name: web}
spec:
  machineClassRef: {name: small}
  power: "On"
  interfaces:
    - name: eth0
      attachment:
        className: evpn
        ref: {apiGroup: evpn.ectobase.dev, kind: Network, name: blue}
  volumes:
    - name: root
      volumeRef: {name: web-root}
```

```mermaid
sequenceDiagram
  participant R as Central controllers
  participant P as Provider controllers
  participant B as Broker
  participant C as Cell host scheduler
  participant H as Computelet
  participant E as Host ERI
  R->>P: Resolve instance and request grants
  P-->>R: Constrained with eligible cells
  R->>P: Set cellRef on instance and grants
  P-->>B: Ready grants with opaque context
  B->>C: Replicate assignment and grants
  C->>H: Bind hostRef
  B-->>P: Reflect the committed host on each grant
  P->>P: VolumeRuntime.AuthorizeHost for that host
  P-->>B: Authorization with the volume credential
  B->>H: Deliver the authorization to the bound host
  H->>E: Stage volume and attach interface
  H->>E: CreateMachine with concrete devices
  H-->>B: Report observed state and network binding
  B-->>R: Reflect state for this attempt
  B-->>P: Reflect the network binding
  P->>P: NetworkRuntime.Commit and record committedEpoch and committedBinding
```

Arrows between reconcilers represent writes and observations through the API. Each step may retry independently. The [instance controller](../internal/controllers/instance), [scheduler](../internal/controllers/scheduler/controller.go), [broker](../internal/broker/replicate.go) and [host reconciler](../pkg/computelet) implement separate state machines.

1. A persistent Volume progresses from `Pending` through `Provisioning` to `Available` or `Failed`. Its provider can import an [OCI disk](oci-disk-artifact.md). Expansion checks volume use and resolves the class into the instance. A Machine has at least one Volume and boots from the first. A disk on the host itself is a Volume too, of the class `local-ephemeral`, and has a grant like any other.
2. Each grant progresses from `Pending` to `Constrained` to `Ready`. Before scheduling, every grant must be at least constrained. Within one grant any allowed selector may match, with an empty list unrestricted once constrained. Across grants **all** must match the same eligible cell, together with the Machine selector and class capacity. An empty intersection leaves the attempt unscheduled.
3. Providers prepare grants for the selected cell. Storage publishes the volume, without a credential. Network prepares context. First delivery requires every named grant Ready, on that cell and outside deletion. The broker retains central UID labels, makes the local instance the owner of grant copies and strips network `backendRef` and `parameters`. Copies have their own Kubernetes UIDs.
4. The [host scheduler](../internal/hostscheduler/controller.go) selects a live fitting Host. Binding is sticky except for rejection such as insufficient capacity. The volume provider then authorizes that host (Section 6.1). The computelet waits for local grants and the authorization, prepares devices, realizes the guest and reports observations. The network provider commits once the execution's grant shows the plugin's binding and the committed host.
5. The [status projection](../internal/controllers/instance/status.go) follows the current epoch only. Machine and instance states are `Pending`, `Running`, `Stopped`, `Paused` and `Terminated`. `Paused` is a guest that stands still since a live migration failed ([operations](operations.md#a-machine-that-is-paused)). Desired power is `On` or `Off`. Scheduling, delivery, host binding, recovery and migration use separate conditions. `Terminated` can trigger recovery. It is not a request to delete tenant resources.

**Three different observations matter for web.** A Ready grant permits delivery. A Running instance tells us the VMM started. A matching binding epoch and `committedEpoch` show that the network backend accepted this attachment. A missing commit can therefore leave a running VM without connectivity. Retry the same binding and surface the failure. Do not start a second VM. The Machine's `NetworkReady` reports only what is wrong (`ClassNotFound`, `NoProvider`, `HostFencingUnavailable`, `ProviderUnavailable`, `BindingConflict`) and is absent otherwise. Add a positive, generation-aware connectivity condition for providers that can verify forwarding, distinguishing backend acceptance from data-plane convergence.

### Changes, loss and handoff today

| Trigger | Reconciliation and durable boundary |
|---|---|
| Power or device edit | Reconcile the current instance and named grants. A guest that runs loses a data disk only when its instance no longer names it, never because a grant is being deleted: hot-unplug the disk, then release its access. Power off waits for no grant, and a stopped machine's disks are released as their grants go. Preserve the boot disk. A host that answers another network binding than the one it reported at this epoch asks for recovery (`BindingChanged`); the backend keeps the first |
| Delete | Finalizers and broker holds retain grants during teardown. Remove guest use, detach or unstage locally, withdraw or unpublish at the backend and release provider state. The Machine stays until its hosts let go. If the holder cannot be reached, require applicable fencing before releasing protected resources. A referenced user Volume or Network has its own lifecycle |
| Lease expires | Pool health passes through a frozen interval before `Lost`. Host watch can request recovery on host loss. Expiry conveys uncertainty, so the epoch is cut off before the Machine starts elsewhere, by itself |
| Recovery | Central lifecycle snapshots required enforcers and subject cutoffs in a Fence. Each enforcer reports `Enforced` or `Failed`; a provider that cannot exclude a lost host reports `Failed` until an operator confirms that the host is off, a network provider only where the class requires it (Section 6.2). Wait for `Complete` before advancing the Machine epoch and releasing holds. A lost host, a VM that terminated and a changed binding are the cell's to recover, by Fences of its own. An epoch whose host is alive is released instead of fenced. If that host lets go of a volume and does not know whether every write arrived, whoever ends the epoch, central or the Machine's cell, fences it (`ReleaseUnsure`). A returning host must reconcile stale holders before reuse |
| Live migration | Manual request or drain starts `Preparing` with an instance that only holds a place (`spec.reservation`): a `MigrationTarget` inside the cell, a `Reservation` in another one. The target gets its grants once the place has a host. Require compatible migration group and dual-hold support. Hand the endpoint to the source in `Migrating`. Source success leads to `SwitchingOver` and a guarded Machine epoch advance. Reconcile target role, grant promotion and source retirement |
| Failed attempt | `RollingBack` reconciles cancellation and target release while rollback is safe. Ambiguous handoff requires positive evidence. `NextEpoch` exceeds both the current epoch and `lastAttemptEpoch`, so retries skip burned targets |
| Offline migration | `Preparing` finds a place first, with an instance of the next epoch that only holds it and has no grants; without one the source is not touched. `Stopping` waits for the guest without a limit and can be taken back. Then the epoch is released, the point of no return: its instance and grants are deleted, and the epoch advances once the source's host let go of them; the next instance gets its grants then. If its host is lost in that time, the Machine is placed anew at a later epoch. A source is fenced only if its host is lost or is not sure of the last writes, or by the operator's order. `Auto` can fall back to offline when allowed. A disk of the class `local-ephemeral` begins empty on the new host |

See the [lifecycle controller](../internal/controllers/lifecycle/doc.go), [migration decisions](../internal/controllers/lifecycle/migration.go) and [handoff implementation](../internal/controllers/lifecycle/attempt.go). The instance controller initializes `Machine.status.epoch`. Central lifecycle owns advances thereafter. Each one gives the cell a range of 1000 epochs, and the cell takes the Machine from one to the next of these by itself, also without central.

### Introducing reservations without a dependency cycle

In Section 5, run Reserve **after constraints and before first delivery**. Send an immutable request with class resources, topology, provider requirements and operation ID to the candidate cell over a separate reservation resource. It must be readable before Ready grants exist. Persist the chosen cell and token, prepare grants and commit the allocation only for the matching attempt. Require both committed allocation and deliverable grants before host execution. A committed allocation alone cannot start a guest. Reconcile expired holds and unwind provisional grants before another placement. Keep capacity reserved during uncertain cleanup.

# 5. Hierarchical placement and devices

The central scheduler selects a suitable cell. The cell scheduler selects and reserves a concrete host, CPU/memory, devices and relevant locality. A capacity advertisement is a hint, not a claim.

## Resource providers and topology

Inside the cell, model each host, NUMA zone, physical accelerator, PCI device and connectivity group with inventory, capabilities, consumable quantities, allocation state, topology relationships and health. A single physical GPU cannot be independently sold as both an entire passthrough GPU and every possible MIG or vGPU profile. Represent shared parent counters and mutually exclusive partitions.

Example: two cells each have eight free H100 GPUs. If cell A has two GPUs free on each of four hosts and cell B has eight on one host, an eight-GPU VM only fits in B, assuming the other resource constraints match. Aggregate GPU count alone would select incorrectly.

```mermaid
flowchart TB
  a["Cell A · 8 free GPUs"]:::central
  b["Cell B · 8 free GPUs"]:::central
  ah["H1  ■■□□□□□□<br/>H2  ■■□□□□□□<br/>H3  ■■□□□□□□<br/>H4  ■■□□□□□□"]:::neutral
  bh["H1  ■■■■■■■■<br/>H2  □□□□□□□□<br/>H3  □□□□□□□□<br/>H4  □□□□□□□□"]:::neutral
  an["Maximum 2 GPUs per host<br/>8-GPU request: infeasible"]:::danger
  by["Maximum 8 GPUs per host<br/>8-GPU request: potential fit"]:::host
  a --> ah
  b --> bh
  ah --> an
  bh --> by
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 7. Equal aggregate capacity can hide fragmentation: only cell B has an eight-GPU allocation on a single host (filled squares = free; empty squares = unavailable).*

```mermaid
flowchart TB
  h["Hypervisor · 128 CPUs · 1 TiB"]:::central
  n0["NUMA 0<br/>64 CPUs · 512 GiB"]:::cell
  n1["NUMA 1<br/>64 CPUs · 512 GiB"]:::cell
  g0["GPU group 0<br/>GPU 0–3 · interconnect"]:::host
  g1["GPU group 1<br/>GPU 4–7 · interconnect"]:::host
  p0["RDMA / PCIe<br/>SR-IOV VFs"]:::neutral
  p1["RDMA / PCIe<br/>SR-IOV VFs"]:::neutral
  h --> n0
  h --> n1
  n0 --> g0
  n0 --> p0
  n1 --> g1
  n1 --> p1
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 8. Illustrative resource-provider tree; actual NUMA/device connectivity is discovered on each host.*

For each cell publish, by hardware class (aggregates, never a central view of the cell's internal host groupings):

- Hardware class and traits (model, memory, form factor, allocation mode, interconnect, CPU architecture, RDMA).
- Capacity, allocated, outstanding reserved, unavailable and free quantities using disjoint accounting categories.
- Topology summaries: largest free compatible group per host, histogram of available group sizes, eligible hosts.
- Estimated fit count for each supported VM flavor, evaluated independently across CPU, memory, devices and locality.

```yaml
cell: cell-07
hardwareClass: h100-sxm
epoch: 12
generation: 1842
observedAt: "2026-12-17T10:00:00Z"
validForSeconds: 30
schedulingReady: true
traits:
  gpu.model: NVIDIA-H100
  gpu.allocationMode: passthrough
  gpu.interconnect: NVLink
  network.rdma: "true"
gpu:
  capacity: 256
  allocated: 160
  reserved: 8
  unavailable: 4
  available: 84
topology:
  maxCompatibleFreeGPUsPerHost: 8
  hostsWithAtLeast: {"1": 24, "2": 18, "4": 9, "8": 2}
flavorAvailability:
  gpu.h100.1: {estimatedFitCount: 64, eligibleHosts: 24}
  gpu.h100.4: {estimatedFitCount: 10, eligibleHosts: 7}
  gpu.h100.8: {estimatedFitCount: 2, eligibleHosts: 2}
```

These flavor counts overlap; they must never be summed or independently treated as reserved capacity. The publisher excludes protected HA and migration reserves from normal allocatable capacity and flavor fit estimates (see Section 7). For arbitrary VM shapes use on-demand feasibility and reservation queries. A correct cell allocator validates NUMA, interconnect, CPU pinning, memory, devices, SR-IOV and storage/network accessibility together.

## Placement policies

First apply hard constraints: availability zone, hardware model, allocation mode, flavor, tenant policy, locality, freshness, readiness and required traits. Score candidates according to bin packing, spreading, preservation of large contiguous GPU shapes, failure-domain diversity, cost and locality. Choose scoring weights through simulation and production feedback. A two-GPU VM should often consume a two-GPU free block rather than fragment an eight-GPU block.

## Reservation protocol

```mermaid
flowchart TB
  s["Cell summaries / fit counts"]:::neutral
  f["Central scheduler · filter and score"]:::central
  p["Persist operation + chosen cell"]:::central
  r["Cell: atomic resource reserve"]:::cell
  d["Central scheduler · persist decision"]:::central
  c["Cell: commit + durable assignment"]:::cell
  h["Computelet: prepare and boot"]:::host
  q["Timeout: resolve same operation<br/>Do not choose another cell blindly"]:::warn
  s --> f
  f --> p
  p -->|"Reserve"| r
  r -->|"token"| d
  d -->|"Commit"| c
  c -->|"Instance"| h
  r -.->|"unknown"| q
  c -.->|"unknown"| q
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 9. Capacity is a hint, not a reservation. The central scheduler persists attempts before RPCs; the cell owns exact allocation.*

1. Persist the placement operation ID, VM UID, desired generation and quota reservation in the central authority before external side effects. Quota reservations are idempotent and recoverable; use a transaction where the backend permits, or compensating reconciliation.
2. Select a cell from fresh summaries and persist the intended attempt/cell before issuing Reserve.
3. Cell atomically reserves exact local resources, records request ID and returns a token with a limited lifetime.
4. Persist the placement decision and reservation reference before sending Commit. Commit validates identity, generation, token and expiration; persists the committed allocation and an assignment/outbox in the same local transaction or equivalent recoverable protocol.
5. Cell delivers assignment to the host. The computelet journals it, prepares dependencies, starts the VM and acknowledges observed state.
6. Reconcile outcomes and release unused holds; if an external plugin operation fails, execute idempotent compensation only for resources owned by that attempt.

Reserve, Commit, GetReservation and Release must be idempotent. Persist attempts before sending them. On timeout, query the existing attempt; do not blindly retry in another cell while a prior commit outcome is unknown. A prepared, uncommitted reservation may expire. An allocated running instance does not expire because its management session is lost. For cross-cell changes, use fencing and proof of ownership release before issuing a new active assignment.

## Capacity distribution

| Data | Mode | Initial cadence hypothesis |
|---|---|---|
| Hardware capabilities | Change event | On change |
| Cell health | Heartbeat | 5–10 s |
| Capacity summary | Batched delta | 5–15 s |
| Flavor fit | Debounced / dirty cells | 5–30 s |
| Exact feasibility | RPC on demand | During placement |
| Full summary | Periodic snapshot | Every few minutes |

Use epoch and monotonic generation, freshness deadlines and sequence tracking. Ignore stale generations; request a full snapshot on gaps. Rebuild the placement cache after restart. A disconnected cell is excluded from new placement without releasing allocations. Avoid writing every report to central etcd.

# 6. Computelet and plugin contract

The computelet is a host-scoped, kubelet-inspired reconciler, not a fleet scheduler. It manages local VM lifecycle and hardware operations for accepted assignments. It connects outward to the cell-apiserver over mutual TLS. Choose host-scoped Kubernetes LIST/WATCH and status updates for the initial management API, rather than inventing a separate gRPC control protocol. Local runtime, networking, storage and device plugin interfaces remain gRPC-based. Persistent watches, bounded queues, reconnect jitter and backpressure avoid coordinated reconnect storms.

```mermaid
flowchart TB
  api["cell-apiserver"]:::cell
  i["Scoped API client / informer"]:::cell
  ds["Durable accepted assignments"]:::neutral
  rs["Runtime observer"]:::neutral
  rec["Instance reconciler<br/>Ownership + activation gates"]:::host
  j["Operation journal / resource manager"]:::neutral
  vm["Hypervisor runtime"]:::host
  api -->|"LIST/WATCH + status"| i
  i -->|"checkpoint"| ds
  ds -->|"desired"| rec
  rs -->|"observed"| rec
  rec -->|"persist steps"| j
  rec -->|"execute"| vm
  vm -->|"inspect"| rs
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 10. Computelet reconciles only assigned Instances using durable desired state and observed runtime state.*

Maintain a durable checkpoint of accepted assignments, UID, desired generation, activation gate and ownership epochs. An informer cache alone is insufficient if the computelet restarts while the cell API is unavailable. Rebuild runtime observations from the hypervisor, then reconcile the last accepted assignment against runtime state. Explicit deletion/tombstone operations, rather than missing list results, authorize destructive actions. A disconnected host must not promote a shadow instance or resume a suspended source with stale authority.

Enroll each host with a scoped certificate identity (e.g. system:hypervisor:hv-042). A dedicated Host authorizer enforces host ownership for GET/LIST/WATCH and status/Lease writes, including server-side scope for collection subscriptions. It may read its assigned Instances and attachment references, report its own device inventory and renew its heartbeat; it cannot assign itself workloads, alter public VM intent, bump epochs, claim unassigned devices, view other tenants or issue arbitrary deletes. Client-side label/field selectors alone are not authorization. Persisted status is event-driven; host health heartbeats do not expire committed VMs.

```mermaid
flowchart TB
  c["Computelet · desired-state reconciler"]:::cell
  r["Runtime plugin"]:::central
  n["Network plugin"]:::central
  s["Storage plugin"]:::central
  d["Device plugin"]:::central
  rr["KVM / Cloud Hypervisor"]:::host
  nn["SDN / OVS"]:::host
  ss["Storage fabric"]:::host
  dd["GPU / PCI / FPGA"]:::host
  c -->|"gRPC"| r
  c -->|"gRPC"| n
  c -->|"gRPC"| s
  c -->|"gRPC"| d
  r --> rr
  n --> nn
  s --> ss
  d --> dd
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 11. A common computelet owns execution; gRPC plugins encapsulate runtime, network, storage and devices.*

Provider controllers allocate the network resources their model requires, provision volumes and authorize attachments; host-side operations bind ports, stage/attach volumes and prepare runtime configuration. Add a device plugin abstraction for inventory, health and preparation:

```protobuf
service DevicePlugin {
  rpc ListDevices(ListDevicesRequest)
      returns (ListDevicesResponse);
  rpc WatchDevices(WatchDevicesRequest)
      returns (stream DeviceEvent);
  rpc PrepareDevice(PrepareDeviceRequest)
      returns (PrepareDeviceResponse);
  rpc UnprepareDevice(UnprepareDeviceRequest)
      returns (UnprepareDeviceResponse);
  rpc GetDeviceHealth(GetDeviceHealthRequest)
      returns (GetDeviceHealthResponse);
}
```

This is an illustrative contract; message fields, permissions and error semantics must be specified. Each operation carries a resource UID, allocation ID, ownership epoch and idempotency key. Capability/version negotiation, deadlines and retryable versus terminal error codes are mandatory. Drivers must discover existing state after restart and never clean up resources merely because a controller connection vanished.

VM creation typically prepares devices, storage and network before boot. Reverse cleanup is explicit and reconciled; attachment credentials and single-writer ownership must be validated before reuse. No cross-plugin distributed transaction is assumed; use durable step state and compensating actions.

## 6.1. ERI today

The runtime API persists desired work and observed results. ERI is the gRPC contract for executing steps. The [protobuf definitions](../eri/proto/ectobase/eri) and [conformance suites](../eri/conformance) are the implementation reference. All services below use `ectobase.eri.<package>.v1alpha1`.

| Service | Caller and responsibility | RPCs |
|---|---|---|
| Identity | Every endpoint exposes provider, contract version, services, capabilities and readiness | `GetInfo`, `Probe` |
| MachineRuntime | Computelet to VMM provider for a single execution attempt | `CreateMachine`, `GetMachine`, `ListMachines`, `UpdatePower`, `DeleteMachine`, `AttachInterface`, `DetachInterface`, `AttachVolume`, `DetachVolume`, `PrepareMigration`, `Migrate`, `CancelMigration`, `Promote`, streaming `Exec` |
| NetworkPlugin | Computelet to the network host agent for a compatible network device. Its requests name the host | `Attach`, `Promote`, `Detach` |
| NetworkRuntime | [The network provider library](../pkg/networkprovider/doc.go) to provider authority after host binding, during transfer and at release, and per-host readiness | `Commit`, `Withdraw`, `Promote`, `Fence`, `AssessHosts` |
| VolumePlugin | Computelet to the storage host agent for a usable disk. Its requests name the host | `Stage`, `Promote`, `Unstage` |
| VolumeRuntime | [The volume provider library](../pkg/volumeprovider/doc.go) to storage authority for durable data and grants, and per-host readiness | `CreateVolume`, `ExpandVolume`, `DeleteVolume`, `Publish`, `AuthorizeHost`, `Unpublish`, `Promote`, `Fence`, `Unfence`, `AssessHosts` |
| KeyManagement | Contract for wrapped keys and holder lifecycle. End-to-end encryption support still needs provider integration | `WrapKey`, `UnwrapKey`, `Promote`, `ReleaseKey`, `Fence`, `Unfence` |

**Identity across retries.** [Computelet requests](../pkg/computelet/requests.go) use the central MachineInstance UID for the runtime ID and the Machine UID for stable identity. Attachment IDs are original grant UIDs. The network subject is (Machine UID, interface name) at the Machine epoch. The storage subject is the Volume UID with a [separately allocated attachment epoch](../internal/controllers/instance/allocate.go). A disk can outlive a Machine. Never order disk access by comparing epochs from different Machines. Keep the same IDs on retries, reject conflicting reuse and retain stale-holder tombstones across restarts. `Unfence` must never resurrect a retired holder.

**Identity lifetimes.** Each identity in the contract names one thing for one lifetime. None stands in for another.

| Identity | Names | Ends when | Carried by |
|---|---|---|---|
| Provider registration UID | One logical provider installation | Its `VolumePool` or `NetworkPlugin` is deleted. Registered again under the name, it is another provider | `spec.storageProviderRef`, `spec.pluginRef`, a report's `spec.providerRef` |
| Provider process instance ID | One process lifetime of an endpoint | The process exits | `GetInfoResponse.instance_id`, `ProbeResponse.instance_id` |
| Host UID | One host incarnation | The `Host` is deleted. A host recreated under its name and address is another one | `hostRef.uid`, `HostIncarnation.uid` |
| Attachment ID | One logical attachment: the central grant's UID | The grant is released | `attachment_id` |
| Binding revision | One committed binding of an attachment to a host | Never reused: another binding takes a higher revision | `status.hostBinding.revision`, `authorization.bindingRevision`, `binding_revision` |

A provider process restart invalidates no attachment, binding or authorization, so none of them is keyed on an instance ID or compared with one. An instance ID has two uses: a caller that cached a `GetInfo` answer reads it again, and an operator sees that a process restarted.

**Capability, readiness, authorization.** These are three separate answers, and no field gives two of them. A capability (Identity capabilities, `status.capabilities`, a plugin's drivers) is what an implementation supports, and losing a backend never removes one. Readiness (`Probe`, `AssessHosts`, a `Ready` condition) is whether it can provide that now. An authorization (`AuthorizeHost`, the `Authorized` condition, the host-scoped refusals) is whether one operation is permitted. A provider that is not ready may refuse an operation for that reason, but a refusal makes the provider neither unready nor less capable. A placement needs every provider it uses to be ready for the host, the host's MachineRuntime included; a running instance is not disturbed when one is lost ([Provider readiness and placement](deployment.md#provider-readiness-and-placement)).

**Plugin discovery.** The computelet scans one directory (`--plugin-dir`) at every heartbeat. A socket says by its `Identity` which network or volume plugin it is and what it supports. A volume goes to the one plugin that lists its connection's driver; a driver that two plugins list goes to neither. The journal records the plugin that staged a volume, and only that one is asked to promote or unstage it: a replacement that lists the same driver inherits nothing.

**Host-scoped authorization.** The contract separates preparing a volume grant from permitting its use. `Publish` prepares it and returns no credential: core refuses a connection that carries one. The cell commits the execution to a host and records that on its grant as `status.hostBinding`, with a revision that increases with every other binding. The volume provider then calls `AuthorizeHost` for exactly that binding, and stores the answer as `status.authorization` only while the grant still shows the binding it asked for. The API server refuses any other write, so a delayed answer cannot replace a newer binding's.

| `AuthorizeHost` request, against the provider's record | Answer |
|---|---|
| Same revision, host and intent | The same credential |
| Older revision | `STALE_BINDING_REVISION` |
| Same revision, another host or intent | `BINDING_REVISION_CONFLICT` |
| Newer revision, previous credential revoked and its sessions excluded | A new credential |
| Newer revision, before that | `PREVIOUS_BINDING_NOT_REVOKED`, and the caller repeats |

A provider also refuses for a host-wide fence (`HOST_NOT_AUTHORIZED`), an earlier incarnation of the host (`STALE_HOST_INCARNATION`), its own readiness (`PROVIDER_NOT_READY`) and an open integrity incident (`INTEGRITY_INCIDENT`). A refusal removes `status.authorization` and shows on the grant's `Authorized` condition, the Machine's `VolumesAuthorized` and in the message of its `InstanceReady`; the grant stays Ready. A provider may refuse the `Publish` itself under an incident. A grant that was not Ready before then shows `Ready=False/IntegrityIncident`, no host is chosen, and the Machine shows `HostScheduled=False/IntegrityIncident`. Core repeats the call until the cause is gone, except after a stale revision, a revision conflict or a stale incarnation, which only another binding changes. A call without an answer changes nothing.

The request carries the Machine epoch and the volume epoch as separate fields, each compared only with its own resource. The provider reads the committed binding in the cell, and trusts the cell for its own hosts. A backend that scopes a credential by network address (Ceph's `/32` or `/128`) scopes a source and not a Host UID: it cannot tell two incarnations at one address apart. Credentials are therefore unique per attachment and binding, a rebind revokes and excludes the previous one first, and the cell authorizer delivers one only to the incarnation it was given for. A credential that may have been used needs the backend's exclusion before the volume is reassigned; a refusal alone never interrupts a running workload. The [conformance suite](../eri/conformance) holds a VolumeRuntime to these answers. How Ceph implements them is documented with the [Ceph provider](https://github.com/ectobase/ectobase-provider-ceph#readme).

**Device negotiation.** Compare Identity capabilities with the actual grant and host. ERI can describe TAP, vhost-user, VF, vDPA and macvtap, plus block paths, vhost-user block sockets, native storage connections and empty disks. The [Cloud Hypervisor provider](https://github.com/ectobase/ectobase-provider-cloud-hypervisor#readme) supports a subset. Its Ceph path uses [krbd](https://github.com/ectobase/ectobase-provider-ceph#readme) block devices. Exclude unsupported combinations before binding and handle `UNSUPPORTED` at execution. The DevicePlugin sketch above is an extension.

**Gates before every activating call.** Before `AttachInterface`, `Stage`, `CreateMachine`, a power-on, `PrepareMigration` or `Promote`, the [computelet](../pkg/computelet/allocation.go) re-reads its instance copy past every cache, and requires a reserved allocation entry at the instance's UID and epoch, a known role, and every grant copy Ready at that epoch and of that instance. A `Stage` also needs the volume's authorization for exactly this host incarnation, on the grant copy re-read the same way; until then the instance reports `Ready=False/WaitingForAuthorization`. An execution, the instance a cell makes itself for a Machine assigned to it, needs its volumes authorized for exactly this host and binding revision, checked again right before its machine is started, and one without a volume is never started. None of this asks central. Keeping a running guest, adopting it and cleanup pass no gate, and a volume in use is kept when its authorization goes. A call whose outcome it does not know is journaled; unless the provider lists the operation in `eri.ectobase.dev/safe-retry`, the host stays quarantined until the outcome is known.

**Sensitive data.** The volume credential is in `status.authorization` of the execution's grant in the cell, never in central and never in the connection context. In the cell, the cell's controllers, the provider of the grant's pool and the host that the execution is bound to read it. Treat reads, watches, snapshots and backups as secret access, encrypt at rest and redact before logging. Prefer scoped redemption handles when the authority can remain available locally. Keep key material out of public objects. Require a tested key renewal path before advertising offline encrypted recovery.

## 6.2. Independent network APIs

Keep the Machine interface small. `attachment.className` selects the implementation, `ref` identifies a same-namespace object by group, kind and name, and `parameters` conveys opaque provider input. The provider defines valid combinations. Core reconciles a `NetworkAttachment` per execution attempt. An independently versioned provider API owns the long-lived intent, any address allocation, policy, routing and cleanup. A class can also offer an ephemeral interface without any tenant network object.

| Provider | Tenant contract | What survives a host change | Eligibility constraint |
|---|---|---|---|
| [EVPN today](https://github.com/ectobase/ectobase-provider-evpn#readme) | `evpn.ectobase.dev/v1alpha1 Network` with IPv4 CIDR and optional MTU | Provider NetworkLease holds IP and MAC per Machine interface and Network. VNI and address claims stay private | Same reachable fabric, guarded TAP and valid route originator |
| Routed IPv6 example | Class with provider parameters requesting a delegated prefix | Provider retains prefix allocation and moves the next hop | Destination can advertise that prefix and suppress the old path |
| VPC example | Typed reference to a provider-owned port | Provider retains port ID, addresses and policy | Destination can enforce the same policy and transfer ownership |
| Direct VF example | Reference to a provider allocation | Only properties the provider explicitly guarantees | Reserve a compatible VF once through the cell allocator. Default to offline moves unless device state and isolation can transfer |

### Classes, plugins and bindings

**Class and plugin.** An operator registers each network provider as a `NetworkPlugin` and offers it through a `NetworkAttachmentClass`, which names the plugin, selects among the attributes that hosts' plugins advertise, and sets the device kinds, `liveMigration` and `hostFencing`. A tenant names only the class. A grant pins the plugin by name and UID and the rest of the class as it was, so an edit affects new grants only. Central places an instance only on a cell with a host profile that serves **all** its interfaces, and the cell binds it only to a host whose ready plugins do. Nothing falls back to a default: an unknown class, or a plugin whose provider does not run, shows on the Machine. A `NetworkPlugin` registered again under its name is another provider, and gets no call for its predecessor's grants.

**Opaque binding.** `NetworkPlugin.Attach` returns the guest's device, with an optional MAC and MTU, and a binding of at most 4096 bytes that only the provider's own backend reads. The computelet writes it to `status.binding`, and core passes it to `NetworkRuntime.Commit` together with the host recorded for the grant. Core compares bindings byte by byte and nothing more: for one attachment on one host a plugin must return the same bytes every time, also after a restart.

**Host fencing.** Whether a provider can cut off a lost host is its capability `eri.ectobase.dev/subject-fencing`: a Fence cuts off the interface on whatever host holds it. Whether an interface needs that is the class's policy, `spec.hostFencing`: `Required`, also when empty, or `NotRequired`. Where it is required and the plugin does not declare the capability, the Machine is not recovered from a lost host: it waits for the host, whose return ends the wait, or for an operator who orders the recovery and confirms that the host is off. Otherwise a recovery waits while the lost host is not cut off and no operator confirmed that it is off. With `NotRequired` the recovery goes on, and a lost host that still runs may use the same MAC and IP address as the recovered Machine. Storage is fenced in both cases ([Host fencing at the network](deployment.md#host-fencing-at-the-network)).

Class revisions that drain, and a schema for `parameters`, are not built.

The [network provider library](../pkg/networkprovider) already offers provider hooks for constraining, preparing and releasing grants. Keep provider-specific Kubernetes clients there or in the provider controller. Validate tenant permission to use the referenced resource, pin its resolved UID and reject replacement under the same name. The provider should retain allocations needed for recovery while denying new uses of a deleting object. Cross-namespace access stays disabled. If introduced, require explicit approval from the target namespace, following the [Gateway API ReferenceGrant model](https://gateway-api.sigs.k8s.io/reference/api-types/referencegrant/).

The host supplies evidence about local setup. Core does not judge a binding's content, and tells the provider the committed host so that it can. For the target, check host identity against independently registered fabric identities and the provider’s lease before accepting a binding. Only that provider may confirm commit, promotion or fencing for its subject. Persist evidence of the provider revision and cutover outcome so an old Withdraw cannot erase a newer binding.

**Why this boundary fits.** [Neutron ML2](https://docs.openstack.org/neutron/latest/admin/config-ml2.html) demonstrates how drivers can use agents or external controllers. Ectobase also needs different tenant object models, so the common layer ends at the attachment lifecycle. The [CSI controller and node split](https://github.com/container-storage-interface/spec/blob/master/spec.md) provides a precedent for separating authority from host preparation. ERI adds explicit migration roles and fencing. Neither precedent establishes the safety of a particular provider.

# 7. Failure model, fencing and recovery

**Runtime continuity is distinct from workload HA.** An isolated host may continue running indefinitely; restoring an instance elsewhere requires a safe proof that its previous owner cannot still execute or write.

| Scenario | Existing VMs | New operations / recovery |
|---|---|---|
| Central IaaS API unavailable | Continue | Pause new placements and ownership transfers. Cells may act only within existing authority |
| Central kube-apiserver or IaaS etcd quorum lost | Continue | Public API may fail; cells reconcile accepted work |
| Central-to-cell partition | Continue | Stop new upstream placements to that cell; continue delegated local work |
| Cell DB quorum lost | Continue | Freeze new allocation/failover until safe consistency restored |
| Computelet restart | Continue | Inspect/adopt runtime; resume journal |
| Hypervisor failure | Affected VMs stop | Cell HA only after reliable fencing and accessible storage |
| Network/storage controller outage | Established paths continue if designed accordingly | New attach/config operations may wait |
| Data-plane fabric failure | May interrupt workloads | Separate network/storage redundancy and recovery required |
| Erroneous central delete or rollout | Potentially affected | Rate limits, scoped authority, safeguards and phased rollout |

## Invariants

- No VM stops merely because it cannot reach a management server.
- Desired state that is missing because central cannot be read, or only from a cache, is not a deletion instruction. An assignment that a live read of an authoritative central does not contain is retired ([Who decides](#who-decides)).
- No active VM is registered to two host ownership epochs simultaneously; enforce at the effective fencing boundary, not just in a database.
- No two owners may acquire a single-writer disk or exclusive PCI allocation.
- No committed allocation is reclaimed because a management heartbeat expired.
- No unconfirmed remote commit permits scheduling a duplicate instance.
- No reconnect applies stale generations or mass-removes local workloads.

Use storage fencing (e.g., enforced writer tokens where supported), network isolation and/or independent host fencing appropriate to the deployment. If fencing cannot be established, freeze failover for that instance. A database epoch alone cannot stop a disconnected QEMU process. Local autonomous restart on the same host is allowed only under documented restart policy and retained ownership.

DR restores are especially sensitive: a restored database can be older than actual running allocations (for central: [Restoring central's database](operations.md#restoring-centrals-database)). Before re-enabling new allocation, isolate the failed authority, reconcile surviving hosts and external attachments, rebuild reservations, and issue a new fenced epoch. Backups cannot substitute for runtime ownership verification.

## Network and storage independence

Existing forwarding/security policy, storage sessions, metadata and DHCP renewal paths must not require central reconciliation. For autonomous recovery and migration, the cell must also be authorized to transfer existing port bindings and volume attachment ownership without depending on the central Kubernetes API. Design credential rollover, plugin restart and host reboot behavior explicitly. Garbage collection must respect disconnected resources. Outage tolerance is bounded by the data plane and by any unavoidable credential or dependency expiration; test these limits rather than promise indefinite operation.

## 7.1. Autonomy and operation authority

Cells are not merely placement shards: each is an independent migration, HA and resource ownership domain. The central control plane owns VM intent, quota, placement policy and cell ownership; the cell owns the concrete host assignment and local execution decisions. A customer request may enter through the central API, but an accepted intra-cell operation must not require synchronous central participation to complete.

| Operation | Authority | Central API required? |
|---|---|---|
| Restart crashed VM on the same host | Computelet under accepted restart policy | No |
| Recover VM on another host in the same cell | Cell HA controller, after effective fencing | No |
| Intra-cell live or cold migration | Cell migration controller | No |
| Host maintenance, evacuation and local rebalancing | Cell under delegated policy | No |
| Customer-requested resize or entitlement change | Central control plane + cell | Normally yes |
| Move a VM between cells | Central ownership coordinator + participating cells | For authorization and ownership transfer |
| Recover after entire cell loss | Central recovery controller | Yes |

**One side looks for a place at any time.** First the cell, once. If a delegated Machine does not run and no healthy host of its cell has room for it, the cell gives it back with one write to its own record, and starts it no more. Then central ends the range without a Fence, as nothing of it runs, and places the Machine in any cell. The cell gives it back only while it reaches central. Otherwise nobody else could start the Machine, so the cell keeps it and goes on looking on its own hosts. So a full cell cuts nobody off, and there is no moment in which both start it. A VM that still runs, as during a drain, is not given back: it runs on until it has a place.

An unplanned host failure is not live migration: volatile guest state is lost unless independently replicated, and restart may entail application downtime. If autonomous recovery is not safe or there is insufficient local capacity, keep the instance Unknown/RecoveryBlocked and escalate rather than automatically expand the failure domain. Outage-triggered mass rebalancing or unnecessary live migration is prohibited by default; local maintenance and recovery may continue under policy.

## 7.2. Intra-cell migration workflow

```mermaid
flowchart TB
  r["Central API<br/>Async notification only"]:::central
  c["Cell migration controller<br/>Reserve · journal · fence · finalize"]:::cell
  a["Source computelet<br/>Running → quiesced"]:::host
  b["Target computelet<br/>Prepared → running"]:::host
  c -.->|"event"| r
  c -->|"local operation"| a
  c -->|"local operation"| b
  a -->|"direct migration stream"| b
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 12. Intra-cell migration stays within the cell authority. Central notification is asynchronous.*

Persist a local migration operation with VM UID, operation ID, expected cell/host epoch, source and destination, selected migration mode, reservation references, durable phase and observed runtime evidence. Enforce one conflicting lifecycle operation per instance. The migration controller is restartable; a new leader adopts the operation by inspecting both hosts and the network/storage authority.

1. Check policy, hypervisor/CPU/machine-type compatibility, runtime and device migration support, source health, network reachability and storage locality.
2. Reserve exact target CPU, memory, devices and relevant temporary network/storage resources while source allocation remains committed. If no compatible reserve exists, defer or reject.
3. Prepare the destination and transfer VM state directly host-to-host over an authenticated migration network; control-plane services coordinate metadata only. For non-shared storage, use an explicitly supported disk-copy mode with capacity and bandwidth checks.
4. Execute the mode-specific cutover: coordinate guest quiescence, network binding and single-writer storage/VM execution ownership; ensure the old authority cannot resume independently before the destination becomes active.
5. Verify the destination is authoritative and healthy, commit the new host allocation and release source resources only after confirming safe completion. Publish a deduplicated event upstream; never await a central acknowledgement.

Before cutover, abort and release target reservations where the migration mode supports safe cancellation. After cutover, reconcile to the authoritative destination; do not assume rollback is possible (some migration modes cannot safely return to the source). If the outcome is uncertain, quarantine the instance and inspect runtime and fencing evidence rather than booting another copy. Use bounded concurrency and bandwidth per host/cell; do not let an evacuation overload storage or the network.

Migration capability is derived from the exact VM configuration and validated against the destination. Standard CPU VMs may support live migration; NUMA/pinned CPU and hugepages require compatible topology; disk migration needs an explicit supported mode; GPU, MIG/vGPU, other PCI passthrough and SR-IOV require device-, driver- and runtime-specific migration support. A flavor must not advertise live migration merely because a GPU of the same model is available. Unsupported live migration can use planned cold migration if allowed.

## 7.3. Autonomous VM recovery and fencing

During a central outage, a cell with explicit offline recovery authority may recover instances on healthy local hosts using its persisted accepted VM intent, policy, resource allocations and network/storage references. Distinguish the following paths:

- Agent crash: adopt the existing runtime; do not restart healthy VMM processes.
- Guest/VM process crash: restart on the same host only if policy permits and ownership remains valid.
- Host failure: fence the previous execution authority, then recover elsewhere if compatible capacity and accessible durable disks exist.
- Entire cell failure: centrally coordinated recovery only after establishing that the old cell cannot still execute the instance or write its storage.

The cell health controller correlates agent heartbeats, independent host/BMC health, hypervisor signals and fabric/storage reachability. Loss of any one signal is not proof of death. A durable recovery workflow must verify effective fencing, reserve a replacement, transfer existing storage and network ownership, rebuild/start according to policy, verify runtime health and report an event upstream. If fencing fails or is ambiguous, block recovery and retain the ownership record. Fencing a host may affect many tenant VMs; apply blast-radius controls, audit and rate limits appropriate to the mechanism.

Recovery preserves data only where the underlying volume or replicated disk is available and safe to attach. Local-only disks may be unrecoverable after host loss. Distinguish recovery time and recovery point objectives from management API availability.

```mermaid
flowchart TB
  l["Host unreachable"]:::warn
  q["Can the cell prove prior<br/>execution / writer is fenced?"]:::neutral
  no["NO / UNKNOWN<br/>Preserve ownership · block recovery"]:::danger
  yes["YES<br/>Reserve compatible target"]:::cell
  a["Transfer bindings / writer ownership"]:::cell
  b["Reconstruct and boot<br/>Verify health"]:::host
  l --> q
  q -->|"no"| no
  q -->|"yes"| yes
  yes --> a
  a --> b
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 13. Host loss is not proof of death. Without effective fencing, block recovery and retain ownership.*

### Two-level ownership epochs

```yaml
instanceUID: vm-12345
ownership:
  cell: cell-07
  cellEpoch: 3
  host: hv-042
  hostEpoch: 18
```

The central authority grants a cell ownership epoch. Within that epoch, the cell owns a monotonic host ownership epoch. An intra-cell move changes the host and increments hostEpoch while keeping cellEpoch unchanged. A cross-cell move requires a new centrally issued cellEpoch; the destination may allocate its own initial hostEpoch. Compare the tuple (cellEpoch, hostEpoch) in the appropriate authoritative context, never compare unrelated cell-local counters alone.

Reject stale commands and attachment requests. Effective fencing must be enforced at the execution or storage/network authority, using mechanisms suitable for the infrastructure (for example independently verified power fencing and enforced exclusive writer capabilities). A database row, an epoch in a payload, or a lease timeout alone cannot stop a disconnected hypervisor and must not be used as proof that it is safe to recover. Management leases must not automatically terminate otherwise healthy committed VMs.

### Cell assignment

Central owns the authoritative assignment of each Machine realization to a ComputeCell. The current implementation represents that assignment through an immutable `MachineInstance.spec.cellRef`, containing the cell's name and UID. Provider grants follow the committed assignment. Execution requires independent authorization and valid resource grants. A separate assignment resource may be introduced when delegated cell-local lifecycle management requires an ownership lifetime independent of individual MachineInstances.

The contract, each part enforced by central (Section 4.2) and tested through kube-apiserver with a cell's own principal:

1. Central is the only principal that commits a `cellRef`. A cell creates no instance or grant and assigns none.
2. A `cellRef` is immutable for the instance's lifetime, for every writer, central's included.
3. A grant (`VolumeAttachment`, `NetworkAttachment`) is assigned only to its instance's committed cell, by name and UID.
4. Reassignment is a new instance at the next epoch, never an edit. The obsolete instance's cell keeps what it holds only to release it, until central retires it.
5. A cell recreated under a name (same name, new UID) inherits no assignment of its predecessor.
6. An assignment alone never authorizes execution: the execution's epoch and role, its binding to a host, and Ready grants are each still required.

Assignment is not authority. The desired configuration, the epoch, the assignment, the role, the host binding, host capacity and storage and network access each have their own record and writer (Section 4.2). When the cell's lifecycle is delegated (Section 7.1), the cell records the assignment it accepted, its hostEpoch, its active and candidate attempt IDs, grant IDs, reservations and operation progress, and the broker reflects a summary tagged with both epochs. Discard reports from obsolete owners. During a partition, expose the last observation with its age and mark freshness unknown.

Revisit a separate assignment resource only if autonomous cell-local lifecycle needs an ownership lifetime independent of a MachineInstance: ownership across several local instance epochs, a delegated budget or set of permitted operations, autonomous host recovery without a central replacement instance, or a durable cross-cell transfer record. Even then, consider extending Machine or MachineInstance first.

### Transition from central epochs to cell authority

Who decides each transition once the cell owns its local lifecycle:

| Operation | Only writer of the decision | Required evidence |
|---|---|---|
| First placement or cell change | Central scheduler (a new instance committed to the cell; a move is the next epoch's instance) | The Machine's current epoch, committed capacity or prepared target hold as appropriate, release or effective exclusion of any former owner before activation |
| Local move, host recovery or drain | Cell lifecycle controller within the accepted assignment | Local quorum, authorized policy, reserved capacity, provider access and source exclusion before replacement runs |
| Publish or revoke access | Authority for that network subject or Volume | Current delegation, holder identity, subject epoch and proof appropriate to the backend |
| Change desired power, delete or revoke entitlement | Central intent controller, acknowledged by cell | Serialized intent revision and explicit release or fencing. Keep deletion pending while the outcome is unknown |

**One writer through cutover.** Initially keep all moves central. Run the new cell controller in observation mode. For an idle Machine, freeze new transitions, reconcile in-flight work, copy active IDs, burned epochs and grant high-water marks, and persist the delegation with a compare-and-swap. Disable the former writer for that assignment at admission and provider boundaries before enabling local transitions. If acknowledgement is lost, read the decision. After delegation, central status is a projection for local moves. The broker must never overwrite cell-owned attempts from stale central replicas. Rollback requires a new recorded handoff and reconciliation of all holders.

**Protocol change.** Current ERI has scalar epochs. Retain the current protocol for centrally managed assignments. For delegated work, negotiate an authority envelope covering cell identity, cellEpoch, hostEpoch, operation ID and permitted subjects. Enforce it at every mutating endpoint, including cleanup and Unfence. Persist the highest accepted authority and reject older calls even after restore. A shared Volume still needs its own serialized grant counter at the storage authority. Move allocation of that counter out of central Volume status for delegated volumes, then project it back. Keep original IDs for existing grants and use immutable origin IDs unique across the installation for attempts created inside a cell. Never reset a scalar epoch or pack two counters into it without a negotiated ordering contract.

**Partition race.** Suppose cell A advances host 18 to 19 while the central controller sees only 18. The central controller cannot safely transfer to B by fencing host 18. It must obtain a durable freeze and complete holder inventory from A, or independently revoke A’s entire delegation at every effective authority and exclude any still-running source. If an authority cannot prove that exclusion, keep B inactive. A recovered A must validate its assignment before starting or resuming any guest. A host disconnected from its cell can preserve a running guest but cannot infer permission to restart one from a checkpoint.

## 7.4. Delegated network and storage operations

Cell-local migration/recovery requires more than existing data paths surviving: new attachment and port-binding operations for an existing instance must work without the central API.

| Operation | Central authority | Cell authority |
|---|---|---|
| Create a tenant network or allocate new entitlement | Yes, or explicitly delegated | Not by default |
| Rebind an interface and preserve provider identity | Authorize intent/policy | Execute through network authority |
| Create a volume or allocate new entitlement | Yes, or explicitly delegated | Not by default |
| Reattach existing authorized volume | Authorize intent/policy | Execute through storage authority |
| Transfer exclusive storage writer ownership | Define constraints | Execute with effective storage fencing |
| Reserve replacement GPU under same entitlement | Define allowed flavor and policy | Execute locally |

A delegated network or volume operation should carry the instance UID, immutable provider subject or volume ID, allocation/operation ID, expected source and destination, cellEpoch and hostEpoch. Backends enforce scope, generation, idempotency, attachment ownership and authorization. A retry or stale instruction cannot rebind the port or reveal the volume to an unauthorized host. The cell should have no unrestricted network provisioning, arbitrary volume access or other-cell authority simply because it has recovery permissions.

Network/storage control services may be shared if their availability and authorization remain independent of central management; established forwarding and volume sessions alone are insufficient to guarantee new bindings during failover. Validate plugin authentication and credentials throughout the supported offline interval.

### What the current providers can guarantee

- **EVPN.** The central controller originates routes and needs its Kubernetes Lease. [Operations and known gaps](https://github.com/ectobase/ectobase-provider-evpn/blob/main/docs/operations.md) document bounded stale routes after leader loss and a lost VTEP’s ability to send to known MACs. Withdrawal alone cannot prove isolation. Test sustained forwarding with the central API down. Separate the durable fabric authority and route origination from the central API failure domain, and require verified ingress filtering or host fencing before promising exclusive recovery.
- **Ceph.** [The RBD provider](https://github.com/ectobase/ectobase-provider-ceph#readme) revokes per-attachment access and uses blocklisting. A disconnected client with valid tickets can escape session-only fencing. Verify complete, stable, dedicated storage addresses and blocklist lifetime, or require independent isolation. Account for other guests affected by host-wide fencing. A lock transition alone cannot establish that the old VM stopped.
- **Cloud Hypervisor.** [The migration relay](https://github.com/ectobase/ectobase-provider-cloud-hypervisor#readme) freezes the source before forwarding Complete and persists markers. A lost response can require operator intervention. Current central epoch advance follows source success. Section 7.7 requires a stronger guarantee that the destination waits for the central decision before running. Require a tested destination resume gate or limit that combination to offline cross-cell moves.

Run delegated provider reconcilers against local grants with access to the relevant independent backend authorities. Persist entitlement handles, supported operations and policy revisions in the cell before disconnection. Never run two uncoordinated EVPN originators or Ceph grant allocators for the same subject. If the provider only works against central, advertise connected-only moves. Measure steady-state traffic survival and ability to make new bindings separately.

## 7.5. Reserve compatible HA and maintenance capacity

Distinguish physical capacity, normal allocatable capacity, committed and temporarily reserved resources, protected HA headroom and migration headroom. Headroom is a placement policy, not a separately existing device; avoid double counting in inventory. Normal availability advertisements subtract protected headroom, while the cell can explicitly draw from it for authorized recovery.

A homogeneous 32-host cell with eight GPUs per host tolerating one host failure needs at least one host's equivalent spare capacity (3.125% of installed capacity, or eight GPUs), assuming otherwise identical hosts, surviving fabric and movable workloads. This is a lower bound, not a guarantee. A collection of eight single-GPU fragments on different hosts cannot recover an eight-GPU instance. Account for NUMA/CPU/memory, accelerator models and connectivity, exclusive devices, port/volume accessibility, power/rack failures and maintenance overlap.

Use topology-aware N+M headroom and placement simulations for advertised HA classes. Bound migration concurrency and account for temporary allocation of both source and destination. Explicitly report degraded HA capacity; decide whether to reject new placements, defer maintenance, or escalate when the protected reserve is exhausted. A cell cannot promise failover of all workloads if migration or recovery depends on unavailable hardware or data.

## 7.6. Per-VM policy and cross-cell escalation

Attach resolved availability policy to each accepted assignment. The following illustrates a policy shape, not finalized API fields:

```yaml
spec:
  availabilityPolicy:
    hostFailure:
      action: RestartInCell
    liveMigration:
      enabled: true
      scope: Cell
    maintenance:
      action: MigrateIfPossible
    cellFailure:
      action: CrossCellRecovery
    recovery:
      requireFencing: true
      preserveVolumes: true
      preserveNetworkIdentity: true
```

Candidate service classes include standard (same-host restart), HA (local recovery), dedicated (fixed hardware or licensing constraints), maintenance-resilient (eligible automatic migration) and disaster recovery (coordinated recovery beyond the owning cell). Resolve policy before assignment and retain it locally; a central outage must not silently broaden permission.

Cross-cell moves are exceptional. Require a durable central ownership-transfer decision, target reservations, verified source release/fencing, storage and network handoff, and a new instance at the next epoch committed to the destination cell. An authorized transfer may complete a previously durably decided safe step during a coordinator outage; otherwise pause safely without competing ownership. Do not autonomously launch the VM in a different cell based on an unreachable source. Initially prioritize same-host restart, intra-cell recovery and migration, followed by autonomous evacuation and required cross-cell migration. Cross-cell cold migration is the baseline mobility capability; live migration between cells is a required capability for the explicitly eligible initial configuration described in Section 7.7. Cross-cell disaster recovery is distinct and requires validated fencing and durable data access. The cross-cell VM mobility contract applies independently of deployment profile; it does not imply support for migrating a cell controller between profiles.

Nova Cells v2 provides a relevant precedent: its documentation distinguishes supported cross-cell cold migration/resize from intra-cell live migration and evacuation [11]. This is a precedent, not a requirement to replicate Nova's implementation.

## 7.7. Cross-cell live migration: coordinated ownership handoff

The central cross-cell migration controller is the coordinator, not the data plane. It uses authenticated clients to both cell API servers and network/storage authorities. Each cell has its own migration controller; computelets run a common migration executor for both local and cross-cell moves. The QEMU/KVM migration channel runs directly between source and destination hosts over a secured, bandwidth-limited migration fabric. No VM memory or disk data travels through API servers or etcd.

```mermaid
flowchart TB
  r["iaas-apiserver<br/>CrossCellMigration + ownership"]:::central
  rc["Cross-cell migration controller"]:::central
  a["Source cell-apiserver"]:::cell
  b["Target cell-apiserver"]:::cell
  ac["Source migration controller"]:::cell
  bc["Target migration controller"]:::cell
  ah["Source computelet<br/>Running VM"]:::host
  bh["Target computelet<br/>Shadow VM"]:::warn
  r -->|"observe / commit"| rc
  rc -->|"source operation"| a
  rc -->|"target operation"| b
  ac -->|"client"| a
  bc -->|"client"| b
  a -->|"assignment"| ah
  b -->|"assignment"| bh
  ah -->|"direct migration stream"| bh
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 14. Central cross-cell coordinator controls the handoff; migration bytes flow directly between hypervisors.*

### Central and cell-local migration objects

The central CrossCellMigration is the durable operation intent. Source and destination each reconcile an InstanceMigration object referencing the same immutable migration ID and VM UID. Persist source and destination cells, expected source epoch, proposed target epoch, desired generation, reservation references, durable phase, migration capabilities and observed outcomes. Serialize conflicting lifecycle/placement actions on the VM while this operation is active.

```yaml
# Proposed resource, not served today
apiVersion: compute.ectobase.dev/v1alpha1
kind: CrossCellMigration
metadata:
  name: migration-123
spec:
  machineRef: vm-production-01
  machineUID: vm-12345
  sourceCell: cell-07
  targetCell: cell-12
  migrationMode: Live
  maxDowntimeMs: 500  # target, not a guarantee
status:
  phase: Preparing
  sourceCellEpoch: 3
  proposedTargetCellEpoch: 4
```

```yaml
# Proposed resource, not served today
apiVersion: runtime.ectobase.dev/v1alpha1
kind: InstanceMigration
metadata:
  name: migration-123
spec:
  role: Source
  machineInstanceRef: instance-86210
  targetCell: cell-12
  expectedCellEpoch: 3
status:
  phase: WaitingForDestination
---
# Proposed resource, not served today
apiVersion: runtime.ectobase.dev/v1alpha1
kind: InstanceMigration
metadata:
  name: migration-123
spec:
  role: Destination
  machineUID: vm-12345
  sourceCell: cell-07
  proposedCellEpoch: 4
status:
  phase: ReservingResources
```

The proposed target Instance is a shadow representation created with an explicit execution gate. Reserve its resources and prepare a non-executing runtime to receive migration state; ordinary Running reconciliation cannot activate it. Provisional target resources coexist with committed source resources. A hold may expire before an operation commits, but cleanup must not reclaim a target while the handoff outcome is ambiguous.

```yaml
spec:
  machineUID: vm-12345
  hypervisorName: hv-091
  powerState: Running
  activation:
    mode: MigrationTarget
    migrationRef: migration-123
    ownershipEpoch: 4
    enabled: false
```

```mermaid
flowchart TB
  v["Public VM UID vm-12345<br/>Owner cell-07 · epoch 3"]:::central
  a["Source Instance · cell-07<br/>Epoch 3 · committed resources<br/>RUNNING / ACTIVE"]:::host
  b["Target shadow Instance · cell-12<br/>Proposed epoch 4 · reserved resources<br/>EXECUTION DISABLED"]:::warn
  v -->|"authoritative"| a
  v -.->|"provisional"| b
  a -->|"pre-copy"| b
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 15. One VM identity, two temporary representations, one execution authority. Shadow activation is gated until ownership and attachments transfer.*

### Execution and commit boundary

```mermaid
flowchart TB
  a["Validate / persist operation"]:::central
  b["Reserve target"]:::cell
  c["Prepare shadow instance"]:::cell
  d["Pre-copy · source running"]:::host
  e["Quiesce source · final state<br/>Durable no-resume gate"]:::warn
  f["COMMIT: compare-and-swap owner<br/>Cell epoch 3 → 4"]:::warn
  g["Verify fenced network + storage<br/>Activate destination"]:::host
  h["Verify / release source / finalize"]:::cell
  x["Abort before commit only<br/>Prove old owner may resume"]:::danger
  y["Unknown result: block activation<br/>Read authoritative decision"]:::warn
  a --> b
  b --> c
  c --> d
  d --> e
  e --> f
  f --> g
  g --> h
  d -.->|"safe abort"| x
  f -.->|"ambiguous"| y
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 16. Cross-cell state machine: pre-copy and reservation precede quiesce; commit transfers ownership, then destination activation is gated on fencing and attachments.*

1. **Validate and authorize.** Verify VM identity, desired generation, source ownership, tenant intent, migration policy, CPU/machine type, runtime and device capability, network identity reachability, volume accessibility and bandwidth. Persist a migration operation and lock relevant conflicting actions.
2. **Reserve target.** Destination cell scheduler reserves the full compatible CPU/memory/device shape and temporary migration capacity using its local transactional allocator. Quota accounting treats this as transitional capacity, not a second customer VM, but resource consumption must be tracked and bounded.
3. **Prepare destination.** Target computelet prepares a shadow VM with execution disabled; stage network policy and attachment access without active duplicate bindings or conflicting writes. Establish scoped authenticated host-to-host migration channel.
4. **Pre-copy.** Source guest continues running while memory transfers. Track dirty rate, elapsed time, downtime estimate and bandwidth. Verify destination readiness before quiescing; if not converging, throttle within policy, defer or abort.
5. **Quiesce and prepare handoff.** Pause source, transfer final state, record a durable no-independent-resume gate at source and verify it is enforced across runtime/controller/host restart. Confirm final state received, destination remains non-executing, and source cannot independently resume or retain conflicting writer access. During ambiguous ownership, neither side may activate.
6. **Commit ownership.** The central authority atomically compares the VM owner, current cell epoch, operation ID and expected desired state/generation and records the destination cell, new monotonic cell epoch and durable commit decision together (one authoritative record or an equivalent storage transaction). A lost acknowledgement must be reconciled by reading this durable decision. Do not retry with a different migration ID or choose another cell.
7. **Activate destination.** Reconcile/verify the fenced storage writer transfer and interface binding switch, validate commit proof and ownership token at the target, commit the destination host allocation and then resume execution. Public VM UID, tenant identity, volume IDs and network identities remain unchanged; central status may converge asynchronously.
8. **Finalize.** Verify runtime and data paths, release source resources only after effective retirement and confirmation, clear the operation lock, publish deduplicated events. Old assignment epochs remain invalid even if the source rejoins.

This is a recoverable multi-party workflow, not an atomic transaction spanning databases, network, storage and the VMM. The authoritative commit is an exclusive ownership decision; a database CAS does not itself fence a guest or storage writer. Enforce resource and execution gates at their effective authorities. Before commit, an authorized abort may re-enable source execution only if the target has never acquired authority and its conflicting access is withdrawn; record the abort so delayed commit cannot succeed. After commit, default to forward recovery; reverting is a new coordinated move with a new epoch, never reusing the old authority.

### Network and storage transfer

```mermaid
flowchart TB
  p["Stable interface subject<br/>Provider identity and policy"]:::central
  a["Before: source active"]:::host
  b["Prepare: source active<br/>Target binding inactive"]:::warn
  c["After commit: target active<br/>Source binding retired"]:::host
  p --> a
  a -->|"Commit MigrationTarget"| b
  b -->|"Activate / verify"| c
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 17. Network cutover: preserve provider identity and transfer forwarding authority from source to prepared target.*

Preserve the provider’s stable interface identity and policy across cells. For EVPN this includes MAC and IP. For routed networks it may be a prefix. Reject a destination that cannot preserve the required semantics.

Use NetworkPlugin.Attach and NetworkRuntime.Commit in target mode to prepare, Promote to switch and Withdraw plus Detach to retire the old holder. Require expected owners, migration ID and epoch checks from Section 7.3. Lower route preference alone cannot keep a target inactive. Verify that delayed cleanup cannot affect the new holder.

```mermaid
flowchart TB
  a["Source host<br/>Current writer"]:::host
  b["Target host<br/>Prepared · no conflicting writes"]:::warn
  s["Shared storage<br/>Stable volume ID"]:::neutral
  v["Fenced attachment transfer<br/>New owner verified before resume"]:::cell
  a -->|"active"| s
  b -.->|"staged"| s
  s -->|"transfer authority"| v
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 18. Shared storage path: stage target access without conflicting writes; transfer fenced writer authority before target resumes.*

Start with shared storage: prepare the destination attachment while preventing concurrent writers, then transfer exclusive writer ownership under enforced fencing. Consider replicated storage pools or live block migration only once the shared-storage path is proven. Storage plugins should expose PrepareAttachmentTransfer, CommitAttachmentTransfer, AbortAttachmentTransfer or equivalent idempotent semantics. The same volume ID remains the user-facing identity. External authority failures may block migration even after a central commit; destination execution remains gated until prerequisites succeed.

### Failure handling and migration modes

| Interruption | Required behavior |
|---|---|
| During validation/reservation | Keep source running; release uncommitted target resources idempotently |
| During pre-copy | Source remains authoritative; continue or safely abort according to policy; do not activate target |
| After quiesce, before known commit | Pause until authoritative commit/abort is established; do not infer safety from a timeout |
| After durable commit | Recover forward at target; resume only with durable proof, completed fencing and data-path handoff |
| During cleanup | Target remains owner; retry release of old resources without touching target allocations |

```mermaid
flowchart TB
  pre["PRE-COPY (initial scope)"]:::central
  p1["Source executing<br/>Iterative memory transfer"]:::host
  p2["Quiesce / final state / commit"]:::warn
  p3["Target executing"]:::host
  post["POST-COPY (deferred)"]:::central
  q1["Source executing<br/>Initial transfer"]:::host
  q2["Target executing<br/>Remaining memory fetched from source"]:::warn
  q3["Target independent"]:::host
  pre --> p1
  p1 --> p2
  p2 --> p3
  post --> q1
  q1 --> q2
  q2 --> q3
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 19. Migration modes: pre-copy completes state transfer before target resume; post-copy temporarily depends on both endpoints. Initial release uses pre-copy.*

Initial support is pre-copy migration with compatible CPU/machine type, migratable devices, common network and shared storage. Pre-copy transfers memory while the source runs, then quiesces it for final transfer/cutover. Dirty-rate convergence and downtime policy determine whether to continue, throttle or abort. A 500 ms API policy is a requested budget, not an SLA. QEMU post-copy starts destination execution before all memory has arrived; during post-copy, loss of either endpoint can compromise the guest [14]. Exclude post-copy initially, particularly across independent cells. Cross-cell disaster recovery and cold migration are separate operations using the same ownership discipline, not synonyms for live migration.

Both local and cross-cell migrations reuse the same computelet prepare/transfer/quiesce/activate/finalize executor. Local migration authority increments the host epoch inside a cell; cross-cell migration additionally advances the centrally maintained cell epoch. Cross-cell movement is supported in consolidated and distributed multi-cell deployments without requiring migration of the cell control planes themselves.

## 7.8. Autonomy acceptance matrix (distributed profile)

| Failure domain | Runtime on healthy hosts | Intra-cell migration / HA | New provisioning / cross-cell |
|---|---|---|---|
| Central API or IaaS etcd unavailable | Continue | Accepted or delegated local work, with local DB and dependencies healthy | New central requests unavailable; no new cross-cell ownership decision |
| Cell DB quorum lost | Continue | No new unsafe ownership transfer; pause/reconcile in-flight work | No new allocations in affected cell |
| Host failure | Other hosts continue | Recover affected VMs only after fencing and with compatible reserve | Healthy cells unaffected |
| Network/storage control unavailable | Established paths continue if supported | Block operations requiring unavailable new bindings or ownership transfer | Restricted |
| Entire cell unavailable | Depends on surviving hosts and data paths | No local coordination assumed | Central recovery, subject to effective fencing and replication/storage accessibility |

For the distributed profile, a proposed acceptance target is 24 hours disconnected from the central IaaS API with healthy local control and data-plane dependencies: verify that existing VMs remain operational, explicitly authorized local migrations complete, and a deliberately failed host's eligible VMs recover safely in the same cell. The duration is a test target, not a guaranteed SLA. Extend the test to cover the longest planned credential rotation, storage session lifetime, maintenance and DHCP/metadata renewal behavior. Measure migration downtime, recovery time, recovery success and headroom depletion.

# 8. Scale and API storage strategy

A dedicated etcd isolates IaaS metadata from management Kubernetes workloads. It does not shard data: every etcd member replicates the same keyspace. More API replicas improve request serving, not consensus write capacity.

etcd documents a 2 GiB default backend quota and 8 GiB suggested maximum in typical environments [3]. Size using measured serialized object sizes and MVCC overhead, not object counts alone.

| Illustrative fleet | Result |
|---|---:|
| Hypervisors | 10,000 |
| VMs/host | 50 |
| Total VMs | 500,000 |
| 4 KiB live metadata/VM | 1.91 GiB raw |
| Per-VM status update every minute | 8,333 writes/s |
| Per-VM status update every hour | 139 writes/s |
| 30-second heartbeat from each host | 333 reports/s before aggregation |

These are arithmetic examples, not measured throughput. Raw live size excludes historical revisions, associated objects, serialization overhead and fragmentation. Workload transitions can be bursty; measure p99 latency under churn, watches and reconnect storms.

For 100 cells with 10 hardware classes each, the placement cache needs roughly 1,000 summaries instead of real-time records for every host/device. Central public VM metadata still scales with number of VMs; it is not eliminated by cells.

## Partitioning sequence

```mermaid
flowchart TB
  api["One central API<br/>Replicated frontends"]:::central
  dir["Project routing"]:::central
  d1["Project shard A"]:::neutral
  d2["Project shard B"]:::neutral
  p["Central placement and ownership controllers"]:::central
  a["Cell A<br/>Local store"]:::cell
  b["Cell B<br/>Local store"]:::cell
  api --> dir
  dir --> d1
  dir --> d2
  p -->|"read intent / commit decisions"| api
  p -->|"assign / report"| a
  p -->|"assign / report"| b
  classDef central fill:#EAF1FD,stroke:#3565AD,color:#18283E
  classDef cell fill:#E7F5F2,stroke:#137E74,color:#18283E
  classDef host fill:#EAF5E8,stroke:#398346,color:#18283E
  classDef warn fill:#FFF2DA,stroke:#A96512,color:#18283E
  classDef neutral fill:#F0F3F7,stroke:#64748B,color:#18283E
  classDef danger fill:#FDEBEC,stroke:#B64A50,color:#18283E
```

*Figure 20. Optional project sharding behind one central API. A Machine stays on its project shard when it moves between cells.*

1. Start with one dedicated IaaS etcd. Keep objects small, publish status on transitions and store telemetry separately. Compact installations can share the backend with a cell through a separate keyspace.
2. Scale API replicas and controller workers behind the same endpoint. Keep a single authoritative writer for each placement decision.
3. Separate storage by API resource type when measurements justify it [4]. Preserve atomicity for records that must commit together.
4. If one store becomes a bottleneck, route namespaces or projects to stable shards. Maintain an authoritative directory and per-shard controllers and watch caches. Keep each Machine’s ownership decision on its authoritative shard.

Independent revision streams complicate Kubernetes LIST/WATCH continuation and resourceVersion semantics [5]. An opaque composite token alone cannot guarantee a consistent snapshot across shards. Scope requests to a project or shard and expose an eventually consistent administrative index with explicit freshness and completeness indicators.

API replicas and controller workers should be horizontally scalable where ownership permits. Partition controller work by tenant/shard or cell and use single ownership for conflicting reconciliation. Paginate large lists, bound watch buffers and apply admission rate limiting and backpressure. Keep API availability separate from VM availability.

# 9. Security, operations and observability

- Tenant-facing authentication/RBAC and admission policy at central API; cell and computelet communication uses independently trusted scoped credentials and mutual TLS.
- Each cell can read only its accepted assignments; hosts see only their own assignments and resources. Prevent lateral access and authenticate signed/authorized destructive instructions.
- Protect allocation DBs, TLS keys and image signing roots; support certificate rotation, revocation and offline policy without granting unbounded authority.
- Separate privileged hypervisor/device operations from public request handling. Minimize plugin privileges and validate device/attachment identifiers.
- Roll out cell/controller/agent upgrades in cohorts with compatibility windows and rollback; never require a fleet-wide VM restart.
- Observe central API p50/p95/p99 latency, etcd size, fsync/commit latency, watch lag, placement failure and stale-summary rates, reservation age, reconciliation delay, agent reconnect rates and cell fencing outcomes.
- Retain auditable operation IDs and generation transitions; export logs and usage events independently from the public etcd. Buffer billing events durably during upstream outages and deduplicate on replay.

## Who is trusted with what

Each part has its own identity and can do no more than its row says. What it is trusted with, it can also do wrong: a part that somebody has taken over can do everything in its second column.

| Part | It is trusted with | What limits it |
|---|---|---|
| **Operator** of central or of a cell | everything there. When an operator confirms that a lost host or cell cannot write any more, that is believed: if it is wrong and the provider cannot cut off by itself, two VMs can write to one disk | In central, Kubernetes' RBAC. Only an operator may order `recover`: it takes a verb of its own on `machines`, which a tenant's role must not have. `verbs: ["*"]` contains it ([RBAC](deployment.md#rbac)). In a cell nothing limits an administrator. The word that a whole cell is out, and its readmission, take no verb of their own: whoever may edit ComputeCells can give them |
| **Key of a cell's CA** | everything in that cell. Whoever holds it can issue the certificate of any host, controller or administrator there, and one with which to state that a host let go of a volume, so that two VMs can write to one disk | only where it is kept. A stolen key means a new CA for the cell. It issues no provider: the cell takes those from the providers' CA alone |
| **Key of the providers' CA**, in central | everything a provider can do in any cell. Whoever holds it can say there that an old run was cut off when it was not | only where it is kept. A cell takes nothing but providers from this CA. A stolen key means a [new CA](deployment.md#a-new-key-for-the-providers-ca), which central hands to every cell |
| **Join token of a cell** | as much as the cell in central: whoever holds it can get a certificate of the cell there | it can request that certificate and nothing else, for one hour. `revoked` or a higher `credentialGeneration` on the ComputeCell takes the rights of every certificate that was got with it |
| **Central** | what should exist, and where. It alone decides that a cell is lost, by the cell's heartbeat, and only an operator can take that back | the provider: it refuses an epoch that has ended, whoever asks |
| **Cell**, with its broker | its own hosts and VMs, and what it reports of them | it sees only what central assigned to it. It writes only the status fields that are its own, its hold on central's grants, what its hosts stated when they let go of a volume, and the renewals of its heartbeat Lease. An admission policy of the chart keeps it from the marks that central makes on that Lease. None of its writes may make an object of central's larger than 512 KiB, so that central always has room for what it writes there itself. For a delegated Machine, providers accept its calls only within the range of epochs that central lent it |
| **Host**, with its computelet, plugins and VM processes | the VMs that run on it: their memory, their disks, their traffic, and the credentials for these. It also reports its own size and state, so it can attract more VMs | it sees only the instances and grants bound to it, and writes only its own reports. No other host's binding can be used with its identity |
| **Provider** | its backend, and the answer whether something may be used again | in central it writes only the status of its own registration, Volumes and grants, its part of the reports and Fences, and the labels of its VolumePool, never a spec. Within the status of its own objects it can write any field ([Provider identities](deployment.md#provider-identities)). But it can read every grant of its kind there, with the short-lived credentials that other providers issued. Its certificate for the cells is [taken back](deployment.md#taking-back-a-providers-certificate) in each cell |
| **Tenant** | the Machines, Volumes and networks of its namespaces | RBAC and admission in central. Its role must not contain `runtime.ectobase.dev`: a grant there shows the credential of its volume. It must also leave out `machines/status` and `volumes/status`: the controllers trust what is there, such as the epoch of a Machine. A status that is sent with a create is dropped. It reaches no cell and no host |
| **Guest** | nothing | the machine runtime and the network of its host |

What follows from it:

- **A host is trusted with the VMs on it, and its word counts.** When it says that a VM has stopped and its writes are done, the volume goes to the next host. Every platform that runs VMs trusts its hosts in this way, and root on a host can read the VMs' memory in any case. A host that is taken over can therefore harm its own VMs. How far it can disturb others on the network is up to the network provider, whose guide has to say so (evpn: "What a compromised host can and cannot do").
- **A lost host is not asked.** Its VMs start elsewhere only once each storage provider has cut the old run off for good. A provider that cannot do that says so, and an operator has to confirm that the host is out. At the network this holds only if the class asks for it: with `hostFencing: NotRequired` and a provider that cannot cut off, the VM starts elsewhere although the old run may still send. When a whole cell is lost, the operator's word stands in for the cut at the network.
- **Only the certificate of a host can be retired in a cell.** One of an administrator, the broker or a controller that was stolen works until it expires, or until the cell gets a new CA; one of a provider, in every cell, until it expires or the providers get a new CA. So issue them for a short time.
- **A provider can stop work on a host by refusing it.** If it reports a host as not ready, no VM that needs this provider is placed there. If its plugin refuses, none starts there. VMs that run are not touched. This is wanted, as the provider alone knows whether its backend is safe to use, but it means that a faulty provider can bring all new work to a halt ([Provider readiness and placement](deployment.md#provider-readiness-and-placement)).
- **The name of a host's generation is no secret, but nobody should be able to guess it.** Whoever may order a Fence and knows the name of a generation can have it ended, and that host then gets nothing done under it any more. The name has a random part, and whoever may order a Fence can do worse. This risk is accepted.
- **The target cell of a live move is believed once the guest was ordered there.** Before that, and after the guest stayed where it was, its word that it has the Machine changes nothing. Once the order is out, a cell that lies can have the Machine without its memory, so that it starts anew from its disks there. It still gets no disk that another cell writes to, as the provider decides that.
- **Time gives nobody the right to write.** That a host was silent for too long only starts its recovery. Who gets the disk next is the provider's answer, never a clock's.

# 10. Implementation roadmap and acceptance gates

Start with a connected, single-cell deployment. Preserve the existing Machine API, provider repositories and controller tests. Each stage adds a capability that can be enabled per class or cell after verification.

| Stage | Changes in the code | Exit test |
|---|---|---|
| 0. Record the baseline | Pin compatible revisions of core, ERI and all three providers. Trace one Machine UID across grants, replicas and ERI calls | Boot EVPN + Ceph + Cloud Hypervisor, hot-plug a disk, migrate live and offline, delete and verify no leaked holders. Record actual behavior under central loss |
| 1. Independent networking | Add class registry and local dispatch in `pkg/computelet`, class-aware fit in `internal/hostscheduler` and a second routed test provider. Extend ERI only for demonstrated missing binding semantics | One Machine has EVPN and routed NICs. Restart each agent, remove a class, replace a referenced object and replay stale Withdraw. Verify correct routing, rejection and independent cleanup |
| 2. Standalone cell | Reuse `cmd/ectobase-apiserver` runtime storage. Add direct TLS serving with local authentication, authorization, discovery and host-scoped watches. Serve local Leases for heartbeats and elections. Register each cell. Extract host scheduling and watch from `cmd/ectobase-broker`. Journal computelet work | Stop both management Kubernetes and broker, restart cell services and computelet. Adopt existing guests without duplicate starts. Verify another host cannot read grant context. Repeat in compact and distributed profiles |
| 3. Allocation and assignment | Keep the committed `cellRef` as the cell assignment (Section 7.3; done in M3, with the delivery boundary of Section 4.2). Add Reserve/Commit around `internal/controllers/scheduler` and `internal/hostscheduler`. Persist CPU/RAM holds first, then topology and device claims | Race for the last slot, lose acknowledgements and change leader. Prove one allocation, no use of expired holds and no duplicate VF allocation |
| 4. Local lifecycle | Reuse `internal/controllers/lifecycle` transition logic with a cell-owned record. Introduce delegated ERI and independent provider authorities per Sections 7.3–7.4. Keep unsupported classes central | Partition during local move, race central reassignment, replay old promotion and restore stale state. Verify one owner, one writer and rejection of stale traffic. Pass the disconnected test in Section 7.8 |
| 5. Multiple cells | Add the central transfer decision and two cell operations. Qualify offline first, then gated live transfer per provider combination. Load-test summaries, protected reserves and reconnects | Lose the commit response and restart both cells. Preserve Machine UID and provider identities. Demonstrate destination cannot execute early or source resume late |

**Stage 1 as built (M4).** The class registry, dispatch per plugin and class-aware placement are in core. The control plane's [test](../test/envtest/plugins_test.go) uses two fake plugins: only a host with both accepts the two-interface Machine, a failed second Attach is retried with the same IDs, and a changed class affects new grants only.

## Required failure-injection tests

- Drop EVPN controller sessions beyond graceful restart and send traffic from a fenced VTEP. Reconnect a partitioned Ceph client with cached tickets and no visible session. Require independent proof of exclusion before enabling recovery for either configuration.

- Test compact and distributed installations using identical computelet and cell APIs. In compact/consolidated mode shut down shared management services/store: established VMs remain running and unsafe coordination freezes. In distributed mode isolate the central control plane while the cell continues authorized local recovery and migrations.
- Shut off the central API and etcd quorum during active I/O and network traffic; established workloads keep running.
- Partition cell from the central control plane and host from cell independently; verify no inferred deletion, no new unsafe placement, and ordered reconnection.
- Interrupt Reserve or Commit before and after each durable write/ack; restart controllers; check identical operation IDs converge without duplicate allocation.
- Exhaust or fragment GPU/CPU pools; run concurrent requests and verify capacity accounting and safe rejection.
- Kill computelet/plugin, restart host under declared policies, and exercise unavailable storage or network control services.
- Restore an older cell backup while surviving VMs are present; validate quarantine, adoption and fencing before enabling scheduling.
- Exercise credential rotation and prolonged outage, including DHCP/metadata and volume session renewal.
- Disconnect the cell from central management for a proposed 24-hour test; execute local maintenance migration and inject a fenced host failure; verify recovery, port rebinding, volume ownership and deduplicated reporting on reconnect.
- Crash the migration controller before, during and after cutover, including a lost acknowledgement; verify adoption and at most one active owner. Test destination failure and unsupported rollback modes.
- Fill protected recovery pools and fragment GPU placement; verify normal provisioning cannot consume protected HA capacity and recovery fails safely if no compatible spare remains.
- Interrupt cross-cell transfer after target reservation, while pre-copying, after source quiesce but before known commit, after commit but before activation, and during cleanup; restart both controllers and computelets. Prove the old cell cannot resume after commit, no shadow runs prematurely, and an ambiguous ownership outcome blocks activation until resolved. Verify storage writer fencing and port rebind retries cannot affect new ownership. Test safe abort on non-converging pre-copy and preservation of customer VM UID, IP/MAC and volume IDs.
- Load test API LIST/WATCH, update bursts, cell summary recovery and host reconnect storms; determine cell-size and etcd headroom based on measurements.

# 11. Open decisions

- Target fleet size, architecture mix, VM density and expected churn; management API latency/availability and workload continuity targets. Select supported installation profiles and their minimum infrastructure prerequisites.
- Required offline duration and scope: proposed autonomous intra-cell HA and migration; determine offline target, permitted maintenance, central provisioning and degraded-operation limits.
- Availability classes, protected HA and migration headroom, recovery-time and recovery-point objectives, migration downtime, escalation criteria and cross-cell migration product requirements.
- Cell boundaries relative to racks, zones, network fabrics, storage ownership and failure-budget targets.
- GPU modes and device catalog; custom shapes versus fixed flavors; MIG/vGPU layout management.
- Fencing mechanism, single-writer storage guarantees, network authority and supported live migration modes.
- HA cell database implementation, consensus/failover deployment, backup and recovery ownership.
- Central quota enforcement, revocation of delegated cell permissions during outages and safeguards for operator approvals.
- Public API compatibility requirements for cross-shard LIST/WATCH and future re-sharding.

# References and architecture precedents

The implementation baseline comes from the Ectobase repositories and the IronCore design proposal. The following documentation provides relevant precedents; it does not validate the proposed scale, failure guarantees or operational SLOs.

1. Kubernetes, [API aggregation layer](https://kubernetes.io/docs/concepts/extend-kubernetes/api-extension/apiserver-aggregation/) and [aggregation authentication and authorization](https://kubernetes.io/docs/tasks/extend-kubernetes/configure-aggregation-layer/).
2. Kubernetes, [Considerations for large clusters](https://kubernetes.io/docs/setup/best-practices/cluster-large/) and [node behavior](https://kubernetes.io/docs/concepts/architecture/nodes/).
3. etcd, [System limits](https://etcd.io/docs/v3.7/dev-guide/limit/) and [backend database size considerations](https://etcd.io/blog/2023/how_to_debug_large_db_size_issue/).
4. Kubernetes, [kube-apiserver command-line reference](https://kubernetes.io/docs/reference/command-line-tools-reference/kube-apiserver/) (per-resource etcd overrides).
5. Kubernetes, [API concepts](https://kubernetes.io/docs/reference/using-api/api-concepts/) (resourceVersion, LIST, WATCH and pagination).
6. OpenStack Nova, [Cells v2](https://docs.openstack.org/nova/latest/admin/cells.html) and [cell layout](https://docs.openstack.org/nova/victoria/user/cells-v2-layout.html).
7. OpenStack Placement, [Placement documentation](https://docs.openstack.org/placement/latest/doc-placement.pdf) (inventory, traits and nested providers).
8. Kubernetes, [Dynamic Resource Allocation](https://kubernetes.io/docs/concepts/resource-management/dynamic-resource-allocation/) (device classes, slices and claims).
9. KubeVirt, [Architecture](https://kubevirt.io/user-guide/architecture/) (virtualization controllers and node daemon).
10. Kueue, [MultiKueue](https://kueue.sigs.k8s.io/docs/concepts/multikueue/) (central dispatch and worker admission).
11. OpenStack Nova, [Cells v2 cross-cell move operations](https://docs.openstack.org/nova/2026.1/admin/cells.html), [evacuation](https://docs.openstack.org/nova/2026.1/admin/evacuate.html) and [live migration configuration](https://docs.openstack.org/nova/yoga/admin/configuring-migrations.html) (migration limits, recovery/fencing and storage modes).

12. Kubernetes, [sample-apiserver](https://github.com/kubernetes/kubernetes/blob/master/staging/src/k8s.io/sample-apiserver/README.md) (standalone/aggregated server machinery) and [kubelet reconciliation](https://kubernetes.io/docs/reference/node/kubelet-sync-loop/).
13. Kubernetes, [Node authorization](https://kubernetes.io/docs/reference/access-authn-authz/node/) and [Leases](https://kubernetes.io/docs/concepts/architecture/leases/) (host authorization and heartbeat design precedents).
14. QEMU, [Postcopy](https://www.qemu.org/docs/master/devel/migration/postcopy.html) (migration behavior and failure exposure).

**Conclusion:** Use Kubernetes to manage the cloud, not necessarily to run the cloud. Keep strongly consistent allocation local, upstream state compact and capacity summaries eventually consistent. Co-location is an installation optimization, not an architectural exception; independent physical cell infrastructure is required for autonomous coordination through a complete central outage. Prove autonomous runtime behavior through failure injection before increasing cell or fleet size.
