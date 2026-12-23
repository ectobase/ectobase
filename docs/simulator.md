# The simulator

Status: experimental. The command and the Go packages may change with any version.

`ectobase-sim` runs an Ectobase environment on one machine, as an ordinary user, without KVM or a Kubernetes cluster. Central, the cells, the brokers and the computelets are the real ones. The machine runtimes, networks and storage behind them are [fakes](../eri/fake), so no Machine really boots.

It is not a deployment: every environment is new, and nothing in it lasts longer than its process.

## On the command line

In core's development shell:

```console
$ go run ./cmd/ectobase-sim up
starting 2 cells with 2 hosts each
central  export KUBECONFIG=/tmp/ectobase-sim-1/central.kubeconfig
cell-1   export KUBECONFIG=/tmp/ectobase-sim-1/cell-1.kubeconfig
…
```

Ctrl-C stops it. `up --help` lists the flags. With `--dir`, the log (`sim.log`) and the hosts' files stay after the end.

A Machine needs only the classes that every environment has:

```yaml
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
      emptyDisk: {size: 1Gi}
```

A persistent Volume uses the VolumeClass `standard`.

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

## The Kubernetes binaries

The simulator needs `etcd`, `kube-apiserver` and `kube-controller-manager` in one directory, `--kubernetes-binaries` or `$ECTOBASE_SIM_KUBERNETES_BINARIES`. Core's development shell sets the variable. Nothing is downloaded.

## What is left when it ends

No process, also after a failed start and when the program or test that started it is killed. On systems other than Linux, killing the simulator process itself leaves its children running.
