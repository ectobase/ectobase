# The simulator

Status: experimental. The command and the Go packages may change with any version.

`ectobase-sim` runs an Ectobase environment on one machine, as an ordinary user, without KVM or a Kubernetes cluster. Central, the cells, the brokers and the computelets are the real ones. The machine runtimes, networks and storage behind them are [fakes](../eri/fake), so no Machine really boots.

It is not a deployment: every environment is new, and nothing in it lasts longer than its process. An environment runs for up to a week: the certificates of its Kubernetes API servers end then.

## On the command line

In core's development shell:

```console
$ go run ./cmd/ectobase-sim up
starting 2 cells with 2 hosts each
central  export KUBECONFIG=/tmp/ectobase-sim-1/central.kubeconfig
cell-1   export KUBECONFIG=/tmp/ectobase-sim-1/cell-1.kubeconfig
…
```

Ctrl-C stops it. `go tool ectobase-sim` runs it in [another module](#in-a-go-test). `up --help` lists the flags. With `--dir`, the log (`sim.log`) and the hosts' files stay after the end.

These kubeconfigs are an administrator's. The directory also has those of the parts themselves, with no more than their own rights: `cell-1-principal.kubeconfig` reaches central as the broker of `cell-1` does, with its certificate, and the file gets each new one, and `cell-1-host-1.kubeconfig` reaches the cell as the computelet of that host does.

A Machine needs a Volume, and the classes that every environment has:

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

The disk of a Volume of the class `standard` is persistent. A Volume of the class `local-ephemeral` is a disk on the VM's own host: it keeps its content while the VM is powered off and on, and each new run of the VM, on whatever host, begins with a new one. The network class `flat` is of a second provider, which cannot cut off a lost host.

The class `small` sets `spec.recovery.delegated: true`: central picks the cell, and the cell runs the Machine, recovers it and moves it off a drained host, also without central. A Machine of a class of your own needs that too. It needs a Volume, and can migrate live, inside its cell and between cells, unless that is a local ephemeral disk.

## In a Go test

[`pkg/simtest`](../pkg/simtest) starts an environment for a test, [`pkg/sim`](../pkg/sim) for a program or a `TestMain`:

```go
func TestMachineRuns(t *testing.T) {
	env := simtest.Start(t, sim.Options{Cells: 1})
	c, err := client.New(env.Central().Config(), client.Options{Scheme: scheme})
	// …
}
```

A module outside this repository needs these lines in its `go.mod`:

```
tool github.com/ectobase/ectobase/cmd/ectobase-sim

require github.com/ectobase/ectobase <version>

replace go.opendefense.cloud/kit => github.com/trevex/apiserver-kit <the version in core's go.mod>
```

The `tool` line builds the simulator at the required version of core. `$ECTOBASE_SIM_BINARY` names another one.

Without Go, on x86_64 Linux, use core's Nix package `ectobase-sim`. It brings the Kubernetes binaries along.

## With your own network provider

`sim.Options.Networks` names the NetworkPlugins whose providers you run yourself. They come beside the simulated ones:

```go
env := simtest.Start(t, sim.Options{Networks: []sim.Network{
	{Plugin: "net.example.com", ServiceAccount: "net-controller", SimulatedHostPlugin: true,
		Capabilities: map[string]string{"net.example.com/uplink": "eth1"}},
}})
cfg, err := env.Provider("net.example.com").Config()
```

The simulator registers the NetworkPlugin with that ServiceAccount, and `cfg` reaches central as it. The ServiceAccount has no rights until you give it those of your chart. Core's ClusterRole for network providers and its rule for provider Leases are there already. Apply your CRDs, your networks and a NetworkAttachmentClass too, with `env.Central().Config()`. Prepare the cells as your provider's operator would: if it chooses cells by a label, set that label on the ComputeCells, or your Machines find no cell.

With `SimulatedHostPlugin`, each host has a plugin for it that makes no device, so your controller can be tested without root. `Capabilities` are what your own plugin would say of its host, if your controller chooses hosts by it. Otherwise serve your own plugin on a socket in each `Host.PluginDir()`.

On the command line this is `up --external network/net.example.com,service-account=net-controller,simulated-host-plugin,capability=net.example.com/uplink=eth1`, and the kubeconfig is `provider-net.example.com.kubeconfig` in the environment's directory. A storage provider cannot be replaced yet.

A cell runs each Machine, so your provider has to [serve the cells](deployment.md#a-provider-that-serves-cells-directly) as well, and finds them in central. The simulator gives it a certificate for them and the ConfigMap of the cells that it knows:

```go
opts.Cells = providercell.New(env.Provider("bridge.ectobase.dev").Cells())
```

For a provider that runs as a program, the same is in the environment's directory: `--cell-certificate-dir=provider-bridge.ectobase.dev-cells/certificate`, `--known-cells=provider-bridge.ectobase.dev-cells/known` and `--known-cells-configmap=ectobase-providers/bridge.ectobase.dev-known-cells`.

If something is missing, a Machine with an interface of your network does not start, and says why:

- Without the capability `eri.ectobase.dev/delegation` of your backend, it shows `DelegationReady=False` with the reason `ProviderDoesNotSupportDelegation`, and names the interface and the plugin.
- If your provider serves no cell, the Machine stays `Pending` with `HostScheduled=False/Unschedulable`, and the message names a cell and the plugin.

`ectobase-sim run` has no such flag, because the scenarios must know how a Machine uses your network. Run them from Go, with `simtest.Run` and a `scenarios.Fixture`: its `Network` makes your network in the scenario's namespace and returns the attachment of an interface. In a program, use `scenarios.Run`.

## Breaking things

`ectobase-sim ctl` breaks parts of a running environment, and repairs them:

```console
$ ectobase-sim ctl --dir /tmp/ectobase-sim-1 host kill cell-1-host-1
$ ectobase-sim ctl --dir /tmp/ectobase-sim-1 cell cut cell-2
$ ectobase-sim ctl --help
```

A program does the same with the methods of [`pkg/sim`](../pkg/sim/faults.go): `Host.Kill`, `Cell.Disconnect`, `Central.Stop`, `Provider.Stop` and their counterparts. Some exist only there. `Env.AddCell` starts one more cell while the others run. Three are about the CAs of [live migration](deployment.md#live-migration-and-paused-receive): `Host.KeepsCAs` has a host keep those it has, whatever its cell gets, and `Cell.AddCA` and `Cell.UseNewCA` change the CA of a cell. Two are about a host's plugins: with `Host.FailsCheck` one fails its check for a while, and with `Host.LacksDriver` the host has none for the simulated storage. Two need a certain moment: `Host.LoseAnswers` has the machine runtime do what it is asked for and lose the answer, and `Host.CrashAt` ends the computelet between a call to a provider and the record of its result. `Host.EndMachine` ends a running machine as the death of its VM's process does. `Host.FullOfDisks` leaves a host no room for another local ephemeral disk, and `Host.EphemeralDisks` lists those it has. `Host.Transfers` keeps the live moves from a host under way, or has the guest arrive without the host ever learning it. `Provider.LosesBackend` takes the backend away from a provider whose controller runs on. `Provider.HalfPromotes` has a storage give the target of a live move the right to write, and stop before that is on record. `sim.Attach` gives a program an environment that another process started.

A fault in a part that is not simulated, such as a provider of yours, returns `sim.ErrExternal`.

A host that was declared lost returns by itself after `host start`. A cell does not after `cell join`: an operator readmits it, and [operations.md](operations.md#the-cell-is-healthy-again-readmit-it) says how.

When central or a cell's connection comes back, it can take up to two minutes until all controllers go on, above all after a second interruption within two minutes. Kubernetes clients wait longer after each failed attempt, up to a minute, and may have to do that twice. The brokers do not: they are back within about 10 seconds. Allow for it in a test.

## The scenarios

[`pkg/sim/scenarios`](../pkg/sim/scenarios) checks that the whole system behaves, through the APIs of central and the cells only. `ectobase-sim run --list` says what each scenario checks and needs.

```console
$ ectobase-sim run                          # all, in an environment of their own
$ ectobase-sim run host-loss --output=json
$ ectobase-sim run --attach /tmp/ectobase-sim-1 lifecycle
```

Its exit code says how it ended:

| Exit code | Meaning |
|---|---|
| 0 | Nothing failed, and nothing was INCONCLUSIVE. |
| 1 | A scenario failed or a mandatory one did not run, whatever else happened. |
| 2 | The arguments are wrong. |
| 3 | Nothing failed, but a scenario was INCONCLUSIVE, or the environment did not start, which makes all of them INCONCLUSIVE. **A gate has to count that as "not run", never as green.** |
| 130 | It was interrupted. |

If it does not end with 0, it copies the environment's log and the report to a new directory and says where: in `$ECTOBASE_SIM_LOGS`, or where the system has its temporary files. The rest of the environment goes, unless you named its directory with `--dir`. The Go tests of the simulator, and those that use `pkg/simtest`, keep the log of a failure the same way.

A scenario that is a FAIL or INCONCLUSIVE keeps more, also in a Go test. Its result names a directory (`kept` in the JSON) with the log and with `central.yaml` and a file for each cell: all objects of Ectobase's APIs, the Leases and the Events, as they were when it failed and before it was cleaned up. The credentials in the grants are left out.

In a Go test:

```go
func TestScenarios(t *testing.T) {
	env := simtest.Start(t, sim.Options{})
	simtest.Run(t, env, scenarios.Options{
		Fixture:   scenarios.Fixture{Network: myNetwork},
		Mandatory: []string{"host-loss"},
	})
}
```

A `Fixture` makes the network and the volume class that the Machines of a scenario use. Without one they use the simulated providers.

| Result | Meaning |
|---|---|
| PASS | The system behaved as it should. |
| FAIL | It did not. The text says what was expected, what the APIs showed instead, and where to look. |
| UNSUPPORTED | A provider lacks a capability that the scenario needs. |
| SKIPPED | The environment is too small, a part that has to fail is not simulated, or the fixture returned `scenarios.ErrUnavailable`. |
| INCONCLUSIVE | The machine was too slow, or the environment did not start. What the scenario saw does not count. |

UNSUPPORTED and SKIPPED are no failures by themselves. `Mandatory`, or `--mandatory`, takes names of scenarios and needs, and makes it one if any of them did not run. Use it in CI: a run in which nothing ran is green otherwise. `between-cells` moves a Machine live, so it needs `live-network`: your provider says of a grant that two hosts can hold it. Without that, `deletion` leaves out its live moves, and `drain` and `no-room` expect that central names the network as the reason to move offline. A scenario that did without one of its steps, for example because the machine runtime is not simulated, says so as "left out".

### When the machine is too slow

A host is declared lost after about 10 seconds without a renewal of its Lease. On a machine that is too slow, or whose disk stands still, this happens to a host that nobody cut off. Ectobase then does what it should, and the scenario fails for something that did not happen.

So each scenario runs beside a witness: every 2 seconds a round of the size of a heartbeat, 40 ms of processor time and five writes that have to reach the disk of the environment's directory. It uses none of Ectobase's code. For a host or a cell that was declared lost although no fault explains it, the result depends on the witness:

- The machine let no round of the witness through for as long as the Lease lasts (8 seconds for a host): the scenario is INCONCLUSIVE, whatever else it found. The text names the host or cell and both times.
- It did: the scenario is a FAIL, even if every step passed. Something in Ectobase held the renewal back.

A failure without such a loss stays a FAIL. Its text says so if the machine was slow. Nothing runs again by itself.

The witness knows the faults that were asked for through the simulator, also those of `ectobase-sim ctl`. If you stop or freeze a process of the environment yourself, the loss counts as unexplained. An API server that is slow while the witness is on time does not make a scenario INCONCLUSIVE either, because Ectobase may be what keeps it busy.

If a gate is INCONCLUSIVE again and again, run fewer things beside it, or put the environments in memory with `TMPDIR=/dev/shm`. etcd takes 130 to 140 MB for central and for each cell. The default stays on the disk: that a disk stands still is a part of real life.

After each scenario everything it made is deleted, and it fails if anything is left:

- in the APIs of central and the cells, or in what the hosts report: a machine, an open attachment, or a call of which nobody knows how it ended;
- at the providers: an attachment at a backend, a cell's range of epochs that nobody ended there, a disk or an interface on a host.

A scenario that loses no host and no cell also fails if there was a Fence or a block, even for a moment. After the others, the blocks that a provider still keeps are listed as "still blocked". That is no failure: nothing in core ends such a block today.

What a provider keeps shows in no API. The simulated ones answer `sim.Env.Holdings`. If yours takes the place of one, answer the same for it in `Fixture.Holdings`, for the backend and for your plugin on each host; the name of a plugin's part contains "plugin of ". Without that, the result says for each half that it was not checked. A simulated plugin on the hosts still answers for its half.

The scenarios `ephemeral-disk…` check the local ephemeral disks of the simulated storage, whatever VolumeClass a `Fixture` names.

`hosts-lost` and `hosts-lost-order` need four hosts in a cell, and are SKIPPED with fewer: `ectobase-sim run --cells 1 --hosts 4 hosts-lost hosts-lost-order`.

The scenarios need the fast timings, except `silent-connection` and `no-cell-fits`, which need `--timings default` and are SKIPPED without; name only them then: `ectobase-sim run --timings default silent-connection no-cell-fits` takes about seven minutes. All of them need an environment without other Machines: they fill hosts, stop central and lose cells.

## What a green run proves

There are three levels, and each needs the ones before it:

| Level | Runs against | Proves |
|---|---|---|
| ERI conformance ([`eri/conformance`](../eri/conformance)) | one provider service | the protocol: identity, retries, errors |
| System conformance (the scenarios) | the simulator, with your provider in it | scheduling, reconciliation, authorization, recovery, the lifecycle of Machines |
| Infrastructure qualification | real infrastructure | that storage excludes a fenced host, that networks carry packets, guests, real failures |

A green run of the scenarios says nothing about:

- packets, routes, disks and guests. No VM runs;
- whether a fence works. A simulated provider that says "fenced" proves only that Ectobase asked, waited for the answer and kept the order;
- the kernel, privileges, images, Helm charts and the start of the deployed binaries;
- partitions as they happen on a real network, clocks that differ, and load;
- live migration of a real guest.

It is a reason to go on to the tests on real infrastructure, not to skip them.

## The Kubernetes binaries

The simulator needs `etcd`, `kube-apiserver` and `kube-controller-manager` in one directory, `--kubernetes-binaries` or `$ECTOBASE_SIM_KUBERNETES_BINARIES`. Core's development shell sets the variable. Nothing is downloaded.

## What is left when it ends

No process, also after a failed start and when the program or test that started it is killed. On systems other than Linux, killing the simulator process itself leaves its children running.
