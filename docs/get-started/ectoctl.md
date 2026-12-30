---
title: "Use ectoctl"
description: "The command line program: why a VM waits, switch it, move it, open its console, and an operator's work with cells and hosts"
---

# Use ectoctl

`ectoctl` shows in plain words where a VM runs and what it waits for. It switches VMs on and off, moves
them, opens their consoles, and does the work of an operator that takes more than one step. For everything else use `kubectl`:
you create, look at and delete Machines, Volumes and networks with it.

It is a client like any other. It keeps nothing on your computer, needs nothing in the cluster, and can do
only what your rights in the API allow. With `--dry-run`, a command that changes something prints the
`kubectl` command that does the same, and changes nothing.

## Get it

You need [Nix](https://nixos.org/download/) with flakes. This runs it without installing it:

```sh
nix run github:ectobase/ectobase#ectoctl -- status web
```

This installs it for your user, with the completion for bash, zsh and fish:

```sh
nix profile install github:ectobase/ectobase#ectoctl
```

The development shells of ectobase and of [ectobase-e2e](try-it.md) have it. There, `source <(ectoctl
completion bash)` turns the completion on.

## Which API it talks to

It reads the kubeconfig that `kubectl` reads, and takes `--kubeconfig`, `--context` and `--namespace` (`-n`)
as `kubectl` does. An ectobase has more than one API, and each has a part of the objects:

| Commands | Context |
|---|---|
| `status`, `start`, `stop`, `restart`, `move`, `recover`, `cell`, `readmit` | central: the ectobase API |
| `console` | central. Or the cell's own API, as an administrator of the cell, also while central is away |
| `host` | the cell's own API, as an administrator of the cell |
| `confirm-off` | where the Fence is. The message that asks for it says that |

A command that finds no such objects says which API it needs.

## Your VMs

### See what a VM waits for

```console
$ ectoctl status far
far: Pending
  Place         nowhere yet
  Responsible   central, which looks for a place
  Class         small
  Cells         only with cell=nowhere
  Disks         root: volume far, Pending 1Gi
  Networks      eth0: class standard

It waits:
  - no cell takes it. The message says what each lacks
    machine far: HostScheduled=False/Unschedulable
    "no cell fits, of 2 looked at: 2 excluded by cell selector"
    What to do: let it run in more cells (spec.cellSelector), take a smaller class, or ask your operator
    for room.
```

A VM that runs also shows the serial number of each disk, by which its guest finds it
(`/dev/disk/by-id/virtio-<serial>` on Linux). A disk that the VM does not have yet, or that was removed and is still
in it, says what it waits for:

```console
  Disks         root: volume web-root, Bound 10Gi, serial 0b7e4f2a-1c3d-4e5f-8
                data: removed, serial 6f1c2b7a-0d5e-4a3b-9, still in the VM: volume data waits for the guest to let go of it
```

The line with `HostScheduled=False/Unschedulable` is the condition as the object has it. Look for its reason
in [Machines that wait](../operate/machines.md) or [Volumes that wait](../operate/volumes.md) if you want
to know more.

You need the right to read the Machine and its Volumes. If you may not read more, `status` ends with what it
could not find out. If central does not hear from the VM's cell, the information is old, and `status` says
that and since when. Only those who may read ComputeCells see it.

For [a planned drain](../operate/machines.md#machines-that-their-own-controller-replaces),
`status` checks that the Machine still asks for `External` and that the request is for
its current spec. Confirm the drain and placement with the Machine's controller before
acting. An old or unverified request appears under **Also**. This includes Machines
with a missing or zero generation. The report keeps the reason and omits the eviction
message, which can still ask for deletion after a change.

`-o json` gives the same to scripts. Look in `waitsFor` for current requests and
`notes` for unconfirmed ones.

For a disk or interface added to a running VM, look under **Also**. A note that the host has yet to
see the guest driver activate it has reason `GuestActivationNotObserved` in JSON. Check [inside the guest](../operate/machines.md#a-disk-or-interface-that-the-guest-does-not-see).
The note is optional. It can disappear on a move even if the guest still needs attention.

### Switch it on and off

```sh
ectoctl start web
ectoctl stop web
ectoctl restart web
```

These set `spec.power` and wait. `stop` asks the guest to shut down. A guest that does not is cut off after
10 minutes, and [`stop` says so](../operate/machines.md#a-machine-whose-power-off-had-to-be-forced). With
`--wait=false` they do not wait.

### Move it

```sh
ectoctl move web --to cell-b
ectoctl move web --to cell-b --live
```

The VM shuts down and boots at the new place. With `--live` it moves while it runs, if
[everything involved supports that](../operate/live-migration.md). If you name the cell that it is in, it goes
to another host there.

For the time of the move, the VM's `spec.cellSelector` allows only the new cell. Afterwards it is as before. If
the move is refused, takes longer than `--timeout`, or you press Ctrl-C, `ectoctl` takes it back, and the VM
stays where it is.

!!! warning "If ectoctl is killed during a move"

    Then nothing puts the selector back. The move goes on, and later the VM can only run in that one cell,
    also if that is lost. `ectoctl move` prints the command that puts it right before it begins. Run that.

You may not be allowed to read the cells. Then ask your operator for the labels of the cell, and give them with
`--cell-selector cell=cell-b`.

### Open its console

```sh
ectoctl console web
```

This connects your terminal with the serial console of the VM. Press **Ctrl-]** to leave. Every other key goes
to the guest, including Ctrl-C and Ctrl-D. You need the rights `get` and `create` on `machines/console`, and
your operator has to [switch consoles on](../operate/hosts.md#consoles).

On an empty line, **Ctrl-D** can log you out of the guest shell. The serial console can stay open. Use the
next prompt if one appears. If the console stays quiet, press Enter, or press Ctrl-] and run `ectoctl console web`
again. When the server closes the session normally, `ectoctl` returns you to your local shell.

- **The VM moves, or its host is lost**: the session goes on at the new place, and `ectoctl` says so. While the VM
  runs nowhere, `ectoctl` waits. What you type in that time is lost.
- **Somebody else opens the console**: a VM has one console, so your session ends.
- **Do not paste large files.** A guest that does not read them can lose its VM
  ([limits](https://cloud-hypervisor.ectobase.dev/operate/#console-limits)).
- **Log out before you leave.** The guest does not notice that you are gone, and the next one finds your login.

For scripts there is `ectoctl console web -- uptime`. It types one line into the shell that the guest has on its
console, prints what comes, and ends with the exit status of the command. There has to be a shell without a login. The
line is typed once: if the connection breaks after that, `ectoctl` ends with 255, as it does not know how the command
ended. 254 says that it was not typed.

## For operators

| You want to | Command | Read before |
|---|---|---|
| see which cells take VMs | `ectoctl cell list` | |
| take a cell out of service, or back | `ectoctl cell cordon`, `drain` and `activate` | [Take a cell out of service](../operate/central.md#take-a-cell-out-of-service) |
| see the hosts of a cell | `ectoctl host list` | |
| empty a host, or use it again | `ectoctl host drain` and `undrain` | [Removing a host](../operate/remove-host.md#removing-a-host) |
| cut a VM off that does not go on, and start it anew | `ectoctl recover` | [Order the recovery of an epoch](../operate/machines.md#order-the-recovery-of-an-epoch) |
| say that a lost host is off | `ectoctl confirm-off` | [Confirming that a lost host is off](../operate/remove-host.md#confirming-that-a-lost-host-is-off) |
| take a lost cell back | `ectoctl readmit` | [A lost cell](../operate/lost-cell.md) |

These commands ask before they change something. The question says what you confirm by `yes`. **Read it: for
some of them it has to be true, and nothing checks it.** In a script there is nobody to ask, so there each
needs a flag that says the same, such as `--host-is-off`.

Some orders are rare and dangerous, and `ectoctl` does not have them, such as the exclusion of a whole lost
cell. The guides have the `kubectl` commands.

## In scripts

| Exit status | Meaning |
|---|---|
| 0 | it is done. For `status`: the VM was found, whether it waits or not |
| 1 | it was refused, or failed |
| 2 | the command line is wrong, or a confirmation is missing |
| 3 | it was asked for, and is not over within `--timeout`. It goes on |
| 130 | you interrupted it |

`console VM -- COMMAND` ends with [the status of the command](#open-its-console).

The result is on the standard output. Progress, questions and errors are on the standard error.

## Commands of your own

A command that `ectoctl` does not have is a program: `ectoctl hello` runs `ectoctl-hello` from the `PATH`, with
the rest of the arguments, and ends with its exit status. `ectoctl help` lists the ones that it finds.
[The simulator](../providers/simulator.md) is one, `ectoctl sim`, and ectobase-e2e brings `ectoctl demo`.

[The reference](../reference/cli/ectoctl.md) has every command and flag.
