---
title: "The simulator"
description: "A whole ectobase without virtual machines, to test a provider and to try failures"
---

# The simulator

`ectoctl-sim` runs a whole ectobase on one computer, as an ordinary user, without KVM, root or a
Kubernetes cluster. Central, the cells, the cell agents and the computelets are the real ones. The machine
runtimes, networks and storage behind them are
[simulated](https://github.com/ectobase/ectobase/blob/main/eri/fake), so no VM really boots. Use it to test a
provider of yours in the whole system, and to see what ectobase does when a host, a cell or central fails.

It is experimental: the command and the Go packages can change with any version. It is also no installation.
Every environment is new and ends with its process, and it runs for a week at most, because the
certificates of its API servers end then.

## Start one on the command line

In a checkout of ectobase, in its development shell (`nix develop`):

```console
$ ectoctl sim up
starting 2 cells with 2 hosts each
central  export KUBECONFIG=/tmp/ectoctl-sim-1/central.kubeconfig
cell-1   export KUBECONFIG=/tmp/ectoctl-sim-1/cell-1.kubeconfig
…
```

With `--kubeconfig` it also adds the contexts `ectobase-sim` (central), `ectobase-sim-cell-1` and so on to
the kubeconfig that `kubectl` uses, makes the first the current one, and removes them when it ends. Then
`kubectl` and [`ectoctl`](../get-started/ectoctl.md) work in any terminal. `--kubeconfig=FILE` takes another
file.

Ctrl-C stops it. `up --help` and [the reference](../reference/cli/ectoctl-sim.md) list the flags. With `--dir`, the log (`sim.log`) and the hosts' files stay
after the end. The kubeconfigs that it prints are an administrator's.

Every environment has the classes that a Machine needs. In another terminal, with
central's `KUBECONFIG`, apply this:

```yaml
apiVersion: storage.ectobase.dev/v1alpha1
kind: Volume
metadata: {name: vm, namespace: default}
spec:
  volumeClassRef: {name: standard}
  size: 1Gi
---
apiVersion: compute.ectobase.dev/v1alpha1
kind: Machine
metadata: {name: vm, namespace: default}
spec:
  power: "On"
  machineClassRef: {name: small}
  cellSelector: {matchLabels: {cell: cell-1}}
  interfaces:
    - name: eth0
      attachment: {className: standard}
  volumes:
    - name: boot
      volumeRef: {name: vm}
```

| Kind of class | Names |
|---|---|
| MachineClass | `small` |
| NetworkAttachmentClass | `standard`, and `flat` of a second provider |
| VolumeClass | `standard`, a persistent disk. `local-ephemeral`, a disk on the VM's own host: it keeps its content while the VM is powered off and on, and each new run begins with a new one |

A Machine with a `standard` disk can move live, inside its cell and between cells.

??? note "Act as a part of ectobase, with its rights only"
    The environment's directory also has the kubeconfigs of the parts themselves.
    `cell-1-principal.kubeconfig` reaches central as the agent of `cell-1` does. The file gets each new
    certificate. `cell-1-host-1.kubeconfig` reaches the cell as the computelet of that host does.

### The Kubernetes binaries

The simulator needs `etcd`, `kube-apiserver` and `kube-controller-manager` in one directory,
`--kubernetes-binaries` or `$ECTOBASE_SIM_KUBERNETES_BINARIES`. The development shell sets the variable.
Nothing is downloaded. Without Go, on x86_64 Linux, use the Nix package `ectoctl-sim` of the repository,
which brings them along.

## Break something

`ectoctl-sim ctl` breaks parts of a running environment, and repairs them:

```console
$ ectoctl-sim ctl --dir /tmp/ectoctl-sim-1 host kill cell-1-host-1
$ ectoctl-sim ctl --dir /tmp/ectoctl-sim-1 cell cut cell-2
$ ectoctl-sim ctl --help
```

- **A host** that was declared lost returns by itself after `host start`. **A cell** does not after
  `cell join`: an operator [readmits it](../operate/lost-cell.md#the-cell-is-healthy-again-readmit-it).
- **Allow for up to two minutes** when central or a cell's connection comes back, above all after a second
  interruption within two minutes. Kubernetes clients wait longer after each failed attempt, up to a minute.
  The cell agents are back within about 10 seconds.

A Go program does the same with the methods of
[`pkg/sim`](https://github.com/ectobase/ectobase/blob/main/pkg/sim/faults.go): `Host.Kill`,
`Cell.Disconnect`, `Central.Stop`, `Provider.Stop` and their counterparts. `sim.Attach` gives it an
environment that another process started. Some things can only be done from Go:

| Method | What it does |
|---|---|
| `Env.AddCell` | starts one more cell while the others run |
| `Host.EndMachine` | ends a running machine, as the death of its VM's process does |
| `Host.PowerOff` | ends a host as the loss of its power does, until `Start` or `Reboot` |
| `Host.FailsCheck` | one of the host's plugins fails its check for a while |
| `Host.KeepsRestarting` | one of the host's plugins restarts again and again, and fails every other probe |
| `Host.LacksDriver` | the host has no plugin for the simulated storage |
| `Host.TakesInterfaces` | limits how many interfaces the simulated network takes on the host |
| `Host.LoseAnswers` | the machine runtime does what it is asked for, and the answer is lost |
| `Host.DelaysCalls` | a call arrives only after its caller gave up |
| `Host.CrashAt` | ends the computelet between a call to a provider and the record of its result |
| `Host.FullOfDisks`, `Host.EphemeralDisks` | leaves a host no room for another local ephemeral disk; lists those that it has |
| `Host.Transfers` | keeps the live moves from a host under way, or has the guest arrive without the host ever learning it |
| `Host.MigrationGroup`, `Host.SetMigrationGroup` | read or change the group the machine runtime reports. An empty group rules out live moves. The group survives a reboot |
| `Host.KeepsCAs` | the host keeps the [CAs for live migration](../operate/live-migration.md#the-cas-that-the-hosts-need) that it has, whatever its cell gets |
| `Cell.AddCA`, `Cell.UseNewCA` | change the CA of a cell |
| `Provider.LosesBackend` | takes the backend away from a provider whose controller runs on |
| `Provider.HalfPromotes` | the storage gives the target of a live move the right to write, and stops before that is on record |
| `Provider.TakesBack` | asks a provider to release a range that was only prepared. It refuses once the other cell took over |
| `Provider.Releases` | the same without that condition, as a central that errs would |

A fault in a part that is not simulated, such as a provider of yours, returns `sim.ErrExternal`.

## Use it in a Go test { #in-a-go-test }

[`pkg/simtest`](https://github.com/ectobase/ectobase/blob/main/pkg/simtest) starts an environment for a test,
and [`pkg/sim`](https://github.com/ectobase/ectobase/blob/main/pkg/sim) for a program or a `TestMain`:

```go
func TestMachineRuns(t *testing.T) {
	env := simtest.Start(t, sim.Options{Cells: 1})
	c, err := client.New(env.Central().Config(), client.Options{Scheme: scheme})
	// …
}
```

A module outside of the ectobase repository needs these lines in its `go.mod`:

```
tool github.com/ectobase/ectobase/cmd/ectoctl-sim

require github.com/ectobase/ectobase <version>

replace go.opendefense.cloud/kit => github.com/trevex/apiserver-kit <the version in core's go.mod>
```

The `tool` line builds the simulator at the required version of core. There `go tool ectoctl-sim` runs the
command. `$ECTOBASE_SIM_BINARY` names another binary.

## Test your network provider

1. **Name your plugin** in `sim.Options.Networks`. It comes beside the simulated ones:

    ```go
    env := simtest.Start(t, sim.Options{Networks: []sim.Network{
    	{Plugin: "net.example.com", ServiceAccount: "net-controller", SimulatedHostPlugin: true,
    		Capabilities: map[string]string{"net.example.com/uplink": "eth1"}},
    }})
    cfg, err := env.Provider("net.example.com").Config()
    ```

    The simulator registers the NetworkPlugin with that ServiceAccount, and `cfg` reaches central as it.

2. **Choose the plugin on the hosts.** With `SimulatedHostPlugin` each host has one that makes no device, so
   you can test your controller without root. `Capabilities` are what your own plugin would say of its host,
   if your controller chooses hosts by it. Otherwise serve your own plugin on a socket in each
   `Host.PluginDir()`.

3. **Prepare central as an operator would**, with `env.Central().Config()`: give the ServiceAccount the
   rights of your chart, and apply your CRDs, your networks and a NetworkAttachmentClass. Core's ClusterRole
   for network providers and its rule for the providers' Leases are there already. If your provider chooses
   cells by a label, set it on the ComputeCells, or your Machines find no cell.

4. **Serve the cells.** A cell runs each Machine, so your provider has to
   [serve the cells directly](../operate/providers.md#a-provider-that-serves-cells-directly). The simulator gives
   it a certificate for them, and the ConfigMap of the cells that it knows:

    ```go
    opts.Cells = providercell.New(env.Provider("net.example.com").Cells())
    ```

**A provider that runs as a program.** On the command line steps 1 and 2 are
`up --external network/net.example.com,service-account=net-controller,simulated-host-plugin,capability=net.example.com/uplink=eth1`.
The environment's directory then has `provider-net.example.com.kubeconfig`, and what your program needs for
the cells:

```
--cell-certificate-dir=provider-net.example.com-cells/certificate
--known-cells=provider-net.example.com-cells/known
--known-cells-configmap=ectobase-providers/net.example.com-known-cells
```

If something is missing, a Machine with an interface of your network does not start, and says why:

| What you see | What is missing |
|---|---|
| `DelegationReady=False`, reason `ProviderUnavailable`. The message names the interface, the plugin and a capability | your backend does not declare `eri.ectobase.dev/delegation` or `eri.ectobase.dev/subject-fencing`, so your NetworkPlugin is not Ready. Every network provider has to be able to cut off a lost host |
| the Machine stays `Pending` with `HostScheduled=False/Unschedulable`. The message names a cell and the plugin | your provider serves no cell |

## Test your storage provider { #with-your-own-storage-provider }

`sim.Options.Storages` does the same for a volume provider, by the name of its VolumePool. A storage provider
can only be given from Go, not on the command line:

```go
env := simtest.Start(t, sim.Options{Storages: []sim.Storage{{Pool: "store", ServiceAccount: "store-provider"}}})
cfg, err := env.Provider("store").Config()
opts.Cells = providercell.New(env.Provider("store").Cells())
```

The simulator registers the VolumePool. You give the ServiceAccount the rights of your chart, make the
VolumeClass, and serve your volume plugin on a socket in each `Host.PluginDir()`.

Your plugin runs in your test, and has to share the fate of its host. `Host.BootID` is another one after each
reboot, and empty while the host is off: then everything ends that your plugin keeps in the kernel.
`Host.VolumePluginCertificate` is what it signs its
[release statements](../operate/certificates.md#release-statements) with.

## Run the scenarios

A scenario is a story with an expected end, such as "a host is lost, and its VM runs on another one".
[`pkg/sim/scenarios`](https://github.com/ectobase/ectobase/blob/main/pkg/sim/scenarios) has more than 60 of
them, which look only at the APIs of central and the cells. `run --list` says what each one checks and needs.

```console
$ ectoctl-sim run                          # all, in an environment of their own
$ ectoctl-sim run host-loss --output=json
$ ectoctl-sim run --cells=1 --hosts=2 mixed-groups
$ ectoctl-sim run --attach /tmp/ectoctl-sim-1 lifecycle
```

They need an environment without other Machines: they fill hosts, stop central and lose cells.

`mixed-groups` changes the group of each idle host, as an update can. A drain moves the VM
offline to a host of another group. After the last host gets the update a drain moves it live.
During the next update the host of the VM is lost. The cell must fence the old execution
before the VM starts on a host of the new group. This checks how a cell uses the groups.
Only a test on the hardware can tell whether a provider chose them well.

**With your own provider** run them from Go. A `Fixture` makes the network and the VolumeClass that the
Machines use, and `run` has no flag for it. In a program use `scenarios.Run`:

```go
func TestScenarios(t *testing.T) {
	env := simtest.Start(t, sim.Options{})
	simtest.Run(t, env, scenarios.Options{
		Fixture:   scenarios.Fixture{Network: myNetwork},
		Mandatory: []string{"host-loss"},
	})
}
```

`Network` makes your network in the scenario's namespace, and returns the attachment of an interface.
`Volume` returns the VolumeClass for your storage.

### What some scenarios need

A scenario whose need is not met is SKIPPED or UNSUPPORTED:

| Need | How to meet it |
|---|---|
| `three-cells` | `run --cells 3 next-cell` |
| `four-hosts` | `run --cells 1 --hosts 4 hosts-lost hosts-lost-order` |
| `block-by-address`: a storage that cuts a lost host off by its addresses | `run --block-by-address fence-ends remove-host silent-host-by-address`, in Go `sim.Options.BlockByAddress`. The simulated storage then does that. `host-loss`, `source-cell-lost`, `new-host-lost` and `cell-loss` are tested in such an environment too, the others only without |
| `default-timings` | `run --timings default silent-connection no-cell-fits`, about seven minutes. Name only these two: all others need the fast timings |
| `live-network` | your network provider says of a grant that two hosts can hold it. Without that, `deletion` and `two-tenants` leave out their live moves |

With the fast timings a host has 15 seconds to stop a VM and to let go of one that is over, and not 10 minutes
(`--release-timeout`). `silent-host` shows what happens then. The scenarios `ephemeral-disk…` always check the
local ephemeral disks of the simulated storage, whatever VolumeClass a `Fixture` names.

### What the results mean

| Result | Meaning |
|---|---|
| PASS | The system behaved as it should. |
| FAIL | It did not. The text says what was expected, what the APIs showed instead, and where to look. |
| UNSUPPORTED | A provider lacks a capability that the scenario needs. |
| SKIPPED | The environment is too small, a part that has to fail is not simulated, or the fixture returned `scenarios.ErrUnavailable`. |
| INCONCLUSIVE | The computer was too slow, or the environment did not start. What the scenario saw does not count. |

A scenario that did without one of its steps, for example because the machine runtime is not simulated, says so
as "left out".

`run` ends with one of these exit codes:

| Exit code | Meaning |
|---|---|
| 0 | Nothing failed, and nothing was INCONCLUSIVE. |
| 1 | A scenario failed or a mandatory one did not run, whatever else happened. |
| 2 | The arguments are wrong. |
| 3 | Nothing failed, but a scenario was INCONCLUSIVE, or the environment did not start, which makes all of them INCONCLUSIVE. |
| 130 | It was interrupted. |

!!! warning "In CI"
    - Count exit code 3 as "not run", never as green.
    - Name what has to run with `--mandatory` (in Go `Mandatory`): scenarios, or needs. UNSUPPORTED and
      SKIPPED are no failures otherwise, so a run in which nothing ran would be green.

### Everything has to be gone at the end

After each scenario everything that it made is deleted, and it fails if anything is left:

- in the APIs of central and the cells, or in what the hosts report: a machine, an open attachment, or a call
  of which nobody knows how it ended
- at the providers: an attachment at a backend, a cell's range of epochs that nobody ended there, a disk or an
  interface on a host

**Fences and blocks.** A scenario that loses no host and no cell also fails if there was a Fence or a block,
even for a moment. After the others, once every host is back, each Fence has to end by itself, and no address
may stay blocked. Other blocks that a provider still keeps are listed as "still blocked". That is no failure:
Ceph, for example, ends its own after hours. With a VolumeClass of a `Fixture` the end of the Fences is "left
out" for the same reason.

After central restarts, the simulator resumes the watch from its last event. Before it
reports the watch back it also lists the Fences. If central can no longer replay the
changes, the check counts the Fences on that list and follows changes from there.
It can miss a Fence that appears and disappears during an outage if its history expires.

**Your own provider.** What a provider keeps shows in no API. The simulated ones answer `sim.Env.Holdings`. If
yours takes the place of one, answer the same for it in `Fixture.Holdings`, for the backend and for your plugin
on each host. The name of a plugin's part contains "plugin of ". Without that, the result says for each half
that it was not checked. A simulated plugin on the hosts still answers for its half.

**Two tenants.** `two-tenants` has two namespaces with Machines and Volumes of the same names. After each step
nothing in one namespace may name anything of the other: no reference, condition or event. With a VolumeClass
of a `Fixture` the step with a pull Secret is "left out".

### What a failed run leaves for you

- **The log and the report.** If `run` does not end with 0, it copies them to a new directory and says where:
  in `$ECTOBASE_SIM_LOGS`, or where the system has its temporary files. The rest of the environment goes,
  unless you named its directory with `--dir`. Go tests with `pkg/simtest` keep the log in the same way.
- **The objects.** The result of a scenario that is FAIL or INCONCLUSIVE names a directory (`kept` in the
  JSON) with the log, `central.yaml`, and a file for each cell: all objects of ectobase's APIs, the Leases and
  the Events, as they were when it failed. The credentials in the grants are left out.

### When the computer is too slow

A host is declared lost after about 10 seconds without a renewal of its Lease. On a computer that is too slow,
or whose disk stands still, that happens to a host that nobody cut off. ectobase then does what it should, and
the scenario fails for something that did not happen.

So a witness runs beside each scenario. Every 2 seconds it does a round of the size of a heartbeat: 40 ms of
processor time, and five writes that have to reach the disk of the environment's directory. It uses none of
ectobase's code. If a host or a cell was declared lost although no fault explains it, the witness decides:

- **It got no round through** for as long as the Lease lasts (8 seconds for a host): the scenario is
  INCONCLUSIVE, whatever else it found. The text names the host or cell and both times.
- **It did**: the scenario is a FAIL, even if every step passed. Something in ectobase held the renewal back.

A failure without such a loss stays a FAIL. Its text says so if the computer was slow. Nothing runs again by
itself.

The witness knows the faults that were asked for through the simulator, also those of `ectoctl-sim ctl`. If
you stop or freeze a process of the environment yourself, the loss counts as unexplained. An API server that is
slow while the witness is on time does not make a scenario INCONCLUSIVE either, because ectobase may be what
keeps it busy.

If a run is INCONCLUSIVE again and again, run fewer things beside it, or put the environments in memory with
`TMPDIR=/dev/shm`. etcd takes 130 to 140 MB for central and for each cell. By default it is on the disk,
because a disk that stands still is a part of real life.

## What a green run proves

There are three levels, and each needs the ones before it:

| Level | Runs against | Proves |
|---|---|---|
| ERI conformance ([`eri/conformance`](https://github.com/ectobase/ectobase/blob/main/eri/conformance)) | one provider service | the protocol: identity, retries, errors |
| System conformance (the scenarios) | the simulator, with your provider in it | scheduling, reconciliation, authorization, recovery, the lifecycle of Machines |
| Infrastructure qualification | real infrastructure | that storage excludes a fenced host, that networks carry packets, guests, real failures |

The simulated machine runtime normally says nothing about guest driver activation.
In a Go test, set `fake.MachineRuntime.ActivationDelay` before serving it to model a
guest that takes that long to pick up a new disk or interface. For a device added
while the VM runs, a delay longer than 30 seconds lets you see both reports.
First the runtime has seen no activation for 30 seconds. Once the delay elapses
it reports the activation. Look up the attachment ID in `Machine.volume_activation`
or `Machine.interface_activation` in the ERI reply. A repeated attach keeps the
original time. A restart of the fake drops these observations.

An attached device can lack an activation report. The guest might already use
it. Never remove the device on the strength of a missing event.

In a live move between linked simulated hosts, each execution has its own ID and epoch.
Both must name the same Machine UID and have the same hostname and user data from their
first creation. A repeat cannot change them. If any of the three differs, the transfer
fails before it starts and the source keeps running.

The fake advertises `eri.ectobase.dev/guest-hostname`. The ERI suite checks that a runtime
which offers it accepts a single DNS label and rejects invalid names before taking the
epoch. A move with a hostname needs support on both hosts. The computelet currently
sends neither a hostname nor user data. Checking what a guest reads from its config
drive still takes a real VM.

A green run of the scenarios says nothing about

- packets, routes, disks and guests. No VM runs
- whether a fence works. A simulated provider that says "fenced" proves only that ectobase asked, waited for
  the answer and kept the order
- the kernel, privileges, images, Helm charts and the start of the deployed programs
- partitions as they happen on a real network, clocks that differ, and load
- the live migration of a real guest

It is a reason to go on to the tests on real infrastructure, not to skip them.

## What is left when it ends

No process is left, also after a failed start and when the program or test that started it is killed. On
systems other than Linux, killing the simulator process itself leaves its children running.
