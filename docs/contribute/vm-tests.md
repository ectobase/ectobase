---
title: "Tests with several machines"
description: "Write a test with real hosts and VMs on them, run it with VMs or with containers as its machines, and what containers leave out"
---

# Tests with several machines

Some tests need whole hosts: a systemd, a network and root on each, and VMs that run on them. The providers have such tests, for example for a VM that moves between two hosts. They are [NixOS tests](https://nixos.org/manual/nixos/stable/#sec-nixos-tests), and `lib.vmtest` of core's flake runs them.

A test is written once, and its machines are one of two things:

| | On your machine | On a hosted runner of GitHub |
|---|---|---|
| The machines of the test | NixOS VMs | containers with a systemd and a network of their own |
| Levels of VMs | two: the hosts, and the VMs on them | two: the runner itself, and the VMs on it |

A runner of GitHub is a VM already. With VMs as hosts, the VMs on them are three levels deep. With an AMD processor they are then too slow for a test.

## Write a test { #write }

```nix
checks.vm-move = ectobase.lib.vmtest.mkTest {
  inherit pkgs;
  name = "move";
  machines = lib.genAttrs [ "hosta" "hostb" ] (_: {
    virtualisation.memorySize = 2048;   # MiB
    virtualisation.diskSize = 2048;
    boot.kernelModules = [ "vxlan" "sch_ingress" ];
    environment.systemPackages = [ pkgs.cloud-hypervisor ];
  });
  testScript = builtins.readFile ./move.py;
};
```

- `machines` has a NixOS module for each machine. The other arguments are those of `pkgs.testers.runNixOSTest`.
- The name of the check starts with `vm-`. The group `nix` of CI leaves these out.
- Put `ectobase.lib.vmtest.program { inherit pkgs; }` into the packages of the dev shell. It is the command `vmtest`.
- The script gets the variables `ECTOBASE_VMTEST_*` from the shell. `ECTOBASE_VMTEST_BIN` is the directory of the binaries that you built for the test. The script copies them with `copy_from_host`.

Four rules make a test run both ways:

- **Name every kernel module that the test needs** in `boot.kernelModules`. VMs load them when they boot, and a runner gets the same list. KVM is always there.
- **Containers share one kernel.** They see the block devices and the kernel log of each other, and the kernel names processes by the ids of the runner. Its `/proc` is `/run/host/proc` in a container. Give a device-mapper device a name that no other machine uses.
- **There is no udev in a container.** Use `/dev/dm-0`, not a name below `/dev/mapper`. A program that waits for udev waits for ever: `rbd device map` needs the option `noudev`, and `dmsetup create` needs `--noudevsync`.
- **Only settings `net.*` of `boot.kernel.sysctl` work in a container.** Each has its own, and begins with the defaults of the kernel. All others belong to the runner.

If a test needs real machines, give the reason:

```nix
needsVMs = "a host loses its power, and its kernel and its disks with it";
```

It then has no containers, and fails with this reason where it would get some.

## Run a test { #run }

You need `/dev/kvm` with nested virtualization, and no root. In the dev shell:

```sh
vmtest vm-move                              # with VMs
VMTEST_MACHINES=containers vmtest vm-move   # with containers, in one VM
```

The disks of the machines are below `/tmp`. If that is too small, or in memory, name another directory with at most 50 characters:

```sh
VMTEST_DIR=/var/tmp vmtest vm-move
```

`TMPDIR` changes nothing: it is often too long for the sockets of the machines.

The providers have a `make` target for each test, which builds the binaries first. `VMTEST_MACHINES` works there and with `make ci GROUP=<name>` too. The log begins with what the machines are, the processor and the kernel.

A container of these tests is root on the kernel under it. It loads modules, and leaves devices behind. So `vmtest` starts containers directly only on a hosted runner, which GitHub throws away. On your machine it starts one VM in place of the runner, with the containers in it. That is how to look at a test that fails on GitHub only.

On a hosted runner, `VMTEST_MACHINES=vms` gives a test VMs.

## What containers leave out { #containers }

- Two kernels. A VM that moves stays on one kernel, with one KVM and one clock.
- The kernel of NixOS. The one of the runner is Ubuntu's.
- The boot of a host: its udev, and how it loads its modules.
- The loss of a host. A container that is stopped leaves its mapped disks and devices to the kernel.

So run the tests with VMs before a release, and before you change what they are about.

## The test of the library { #library }

`make ci GROUP=vmtest` runs a small test both ways. It checks that the machines reach each other, that each has its own systemd, boot ID and network settings, and that each can use KVM, taps, traffic control, nftables, krbd, tracing, and loop and device-mapper devices. If a test needs something else of a container, add it to the profile `container` in `lib/vmtest.nix` and to this test.
