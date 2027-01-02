---
title: "Roadmap"
description: "What comes next, and what is still undecided"
---

# Roadmap

ectobase is a prototype. This page says what comes next and which decisions are open, so that you can see where help is
welcome and what not to count on. There are no dates. What works today is in
[Status and limits](../get-started/status.md).

## Next: a network provider on OVN

evpn is the only network provider today, and a simple one. The next is [planned on OVN](https://ovn.ectobase.dev/). It also shows whether the
[contract for networks](../how-it-works/computelet.md#how-networks-stay-independent) holds for a second, different
network, on the same hosts as evpn.

## Then: ready for a first real use

- **High availability**, tested for central and the cells with several replicas and an etcd of several members.
- **Tools for operators**, for what is a procedure by hand today.
- **Measurements**: how fast VMs are placed and recovered, and how large a cell and an etcd can get.
- **The failures that are [not tested yet](../get-started/status.md#what-is-not-tested)**, above all with real VMs.

## Recovery of a central restored from an old backup

Today a restored central shuts down every VM that it does not know
([Restoring central's database](../operate/restore.md#restoring-centrals-database)). The aim:

1. An operator can keep the VMs that were created after the backup before the cells follow the restored central.
2. Central decides for each of them whether to take it over or to end it.
3. What the backends still hold for unknown Machines is released, after the VM was ended or cut off.
4. A volume without an owner stays until somebody decides about it.

## Live migration without the word "experimental"

Live moves work within a cell and between cells, and stay off by default until one combination of providers is
qualified. Missing for that:

- the deadlock in Cloud Hypervisor
  ([cloud-hypervisor#9463](https://github.com/cloud-hypervisor/cloud-hypervisor/issues/9463)) fixed there, or patched
- something that notices a move that does not get on, and ends it
- failures and a cancellation during a move, tested with real VMs

## What is undecided

- **Size:** how many hosts and VMs, how often they change, and how fast the API has to answer.
- **Time without central:** how long a cell has to work alone, and what must still be possible then.
- **Availability:** which classes there are, how much room is kept free for recoveries and moves, how long a recovery
  or a move may take, and how much data it may lose.
- **Where to draw a cell:** by rack, zone, network fabric or storage.
- **[Host devices](host-devices.md)** — how GPUs are offered, whole or in parts, and whether VMs have
  fixed sizes or free ones.
- **Live migration:** which combination of providers is qualified first.
- **A cell's etcd in production:** how many members it has, and who backs it up and restores it.
- **More than one etcd under central:** what LIST and WATCH have to promise then.
