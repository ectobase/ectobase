---
title: "Build a provider"
description: "What a provider is, which ones exist, and what you need to write your own"
---

# Build a provider

A provider connects ectobase with something that runs machines, stores disks or carries networks. It
is a program of its own, in a repository of its own, and talks to ectobase through **ERI**, the
ectobase runtime interface: gRPC services with one conformance suite for all.

## The providers there are

| Provider | Gives you | Good to know |
|---|---|---|
| [cloud-hypervisor](https://cloud-hypervisor.ectobase.dev/) | the VMs, on Cloud Hypervisor and KVM | live migration is experimental |
| [ceph](https://ceph.ectobase.dev/) | persistent disks on Ceph RBD | fences lost hosts at the Ceph cluster |
| [local-ephemeral](https://local-ephemeral.ectobase.dev/) | disks on the host itself | the disk is gone when the VM leaves its host |
| [evpn](https://evpn.ectobase.dev/) | networks over BGP EVPN and VXLAN, with DHCP | a simple reference dataplane |

## What you write

| You connect | You implement | Core's part |
|---|---|---|
| a hypervisor | `MachineRuntime`, on each host | the [computelet](../how-it-works/computelet.md) calls it |
| storage | `VolumeRuntime`, once, and `VolumePlugin` on each host | [`pkg/volumeprovider`](https://github.com/ectobase/ectobase/blob/main/pkg/volumeprovider/doc.go) is the controller around your `VolumeRuntime` |
| a network | `NetworkRuntime`, once, and `NetworkPlugin` on each host | [`pkg/networkprovider`](https://github.com/ectobase/ectobase/blob/main/pkg/networkprovider/doc.go) is the controller around your `NetworkRuntime` |

Every endpoint also serves `Identity`: its name, its capabilities and whether it is ready. Go
providers use core's libraries in their own process.

A storage provider in another language serves its `VolumeRuntime` over gRPC on a Unix socket, and
[`ectobase-volumeprovider`](../reference/cli/ectobase-volumeprovider.md) runs next to it and calls it. No provider
uses this program yet, and no test runs it against a backend. It has no published image: build it with
`nix build github:ectobase/ectobase#ectobase-volumeprovider`.

A network provider needs Go for its controller. It has steps of its own there, such as giving out addresses, and
the library calls them as Go code. [`ectobase-networkprovider`](../reference/cli/ectobase-networkprovider.md) has
none of them, and is only for tests.

A controller of yours has the liveness probe of controller-runtime, which answers only once the manager
runs. Pass the options of the manager through
[`manageroptions.WaitForServer`](https://github.com/ectobase/ectobase/blob/main/pkg/manageroptions/manageroptions.go),
with the kinds of your own API. Otherwise the manager asks its API server for them first, and the
kubelet restarts your controller while that server is away.

## The way there

1. Read [The computelet and ERI](../how-it-works/computelet.md) for the shape of the contract, and
   [Failure, fencing and recovery](../how-it-works/failure.md) for what it protects.
2. Implement the service, and run the
   [conformance suite](https://github.com/ectobase/ectobase/tree/main/eri/conformance) against it.
   It holds a backend to the answers that core relies on.
3. Run your provider in [the simulator](simulator.md): real central, real cells, and failures on
   demand.
4. Follow the [rules for cleaning up](cleanup.md), so that nothing piles up over the years.
5. [Connect it](../operate/providers.md) to an installation.

A storage provider that imports images reads [OCI disk artifacts](disk-artifact.md).
