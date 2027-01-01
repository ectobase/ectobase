# Changelog

## 0.1.0 (2027-01-01)


### ⚠ BREAKING CHANGES

* **migration:** let every class fall back to an offline move ([#94](https://github.com/ectobase/ectobase/issues/94))
* add and remove network interfaces while a VM runs ([#79](https://github.com/ectobase/ectobase/issues/79))
* **eri:** name and protect guest user data on create and retry ([#26](https://github.com/ectobase/ectobase/issues/26))
* **api:** remove the parameters of a network interface
* **eri:** number the calls on a machine's volumes, and give each disk a serial number
* **eri:** MachineRuntime.Exec is Console, with rules for a session
* the program and the image are `ectobase-cell-agent`, the chart's values `cellAgent` and `cell.agentSecret` (default `ectobase-cell-agent`), the Deployment `<release>-cell-agent`. The certificate in that Secret names `ectobase:cell-agent`. The finalizer is `runtime.ectobase.dev/cell-agent`, the Leases are `ectobase-cell-agent.ectobase.dev` and `ectobase-cell-agent-central`, and the metrics begin with `ectobase_cell_agent_`. There is no way to upgrade a running
* **sim:** name the simulator ectoctl-sim
* **chart:** etcd.image is a whole reference and does not follow image.registry and image.tag. If the nodes pull from another registry, copy the image there and set etcd.image.

### Features

* add and remove network interfaces while a VM runs ([#79](https://github.com/ectobase/ectobase/issues/79)) ([2ef2941](https://github.com/ectobase/ectobase/commit/2ef29413ecfbbe4d1338d5e2ce3fb913facd450f))
* **api:** remove the parameters of a network interface ([c1f295a](https://github.com/ectobase/ectobase/commit/c1f295a229bc7f4b6c49e3be1684195a88fd68c7))
* **api:** take at most 28 volumes and interfaces on a Machine ([01760a1](https://github.com/ectobase/ectobase/commit/01760a188a346687a0ce4aa58a1a9e659c78a9d8))
* **cell:** the console of a VM as machineinstances/console ([b061aaa](https://github.com/ectobase/ectobase/commit/b061aaa0103b22b85e501433916fd41d97132a32))
* **central:** the console of a VM as machines/console ([40d1c56](https://github.com/ectobase/ectobase/commit/40d1c568d4f9f99508437a889077c7ff64d9ee46))
* **chart:** central's certificate for consoles, and how to switch them on ([7d965ef](https://github.com/ectobase/ectobase/commit/7d965efc051d559fc2bc7882fbb76d8cc9521551))
* **chart:** run the official image of etcd ([74f4720](https://github.com/ectobase/ectobase/commit/74f4720c0ea41c1480f644f607e09afca12a735e))
* **cmd:** --help lists the flags ([0f15441](https://github.com/ectobase/ectobase/commit/0f15441cb755c80d20476cc669daf1824893e3dd))
* **computelet:** count failed probes before an endpoint is not ready ([#113](https://github.com/ectobase/ectobase/issues/113)) ([5fb9741](https://github.com/ectobase/ectobase/commit/5fb97414bec525aee799d88ce7755ded1b2790e9)), refs [#111](https://github.com/ectobase/ectobase/issues/111)
* **computelet:** plug a new disk into a guest that runs ([bd99086](https://github.com/ectobase/ectobase/commit/bd99086d5845ec172be0d4be0aea568c74147d8f))
* **computelet:** send the journal's number and the disk's serial number to the runtime ([1f574fd](https://github.com/ectobase/ectobase/commit/1f574fd0cc975719370da98cc274122193dccab5))
* **computelet:** serve the consoles of the host's VMs ([4a88bb5](https://github.com/ectobase/ectobase/commit/4a88bb51f8db1b1af0695951c5b571e8907edb23))
* **console:** sessions end when their API server begins to stop ([a95f22d](https://github.com/ectobase/ectobase/commit/a95f22dcfedff119623ff17732bf2934f2eb03b4))
* **docs:** the reference pages come from the code ([c6deae0](https://github.com/ectobase/ectobase/commit/c6deae094f057db99281dbee89bbffb0aebcfbdd))
* **ectoctl:** add the command line program ([506600f](https://github.com/ectobase/ectobase/commit/506600f92b24a894fc2738e77461c6ac7dbee2e1))
* **ectoctl:** console VM opens the serial console ([1dbc68a](https://github.com/ectobase/ectobase/commit/1dbc68a48edfa4fd09894f33f6e7bd81148bada7))
* **ectoctl:** say which disks a VM has, and what the others wait for ([ca66775](https://github.com/ectobase/ectobase/commit/ca6677579f156185f21e0eb26407a9a4b867eeb9))
* **eri:** define the size of guest user data on first creation ([#46](https://github.com/ectobase/ectobase/issues/46)) ([4ce8222](https://github.com/ectobase/ectobase/commit/4ce822259a76b050641204dec6294c74afa3a633)), refs [#20](https://github.com/ectobase/ectobase/issues/20)
* **eri:** give a guest a hostname in its first-boot metadata ([#88](https://github.com/ectobase/ectobase/issues/88)) ([ff37345](https://github.com/ectobase/ectobase/commit/ff373459fbbe2a0d603ce1b901d18be3450e4e1a))
* **eri:** let a volume plugin forget what is over ([5a3ed48](https://github.com/ectobase/ectobase/commit/5a3ed483d59f53855d3ff771a155c9094405f35f))
* **eri:** MachineRuntime.Exec is Console, with rules for a session ([259d900](https://github.com/ectobase/ectobase/commit/259d900f10f13b80081c3c359180dc0c2e30d104))
* **eri:** name and protect guest user data on create and retry ([#26](https://github.com/ectobase/ectobase/issues/26)) ([6d0d60a](https://github.com/ectobase/ectobase/commit/6d0d60a2d2d70680e04dedf2356dd9fbbe29c7fc))
* **eri:** number the calls on a machine's volumes, and give each disk a serial number ([3de37d1](https://github.com/ectobase/ectobase/commit/3de37d188d069245ca6f3aadeac056f9732c501a))
* **eri:** report guest activation of hot-plugged devices ([#96](https://github.com/ectobase/ectobase/issues/96)) ([5611b89](https://github.com/ectobase/ectobase/commit/5611b89b60eaaac2c62fab1a624c8aa95843a4fb))
* **eri:** tell a network plugin how much CPU the Machine has ([3f2eb9f](https://github.com/ectobase/ectobase/commit/3f2eb9f1656535ca14b8820a951cc2484dd7e5f8))
* **eri:** the fake and the conformance suite follow the rules of the console ([aaab339](https://github.com/ectobase/ectobase/commit/aaab339d66a872e312b15cb95fcb53eefa21eb9f))
* **eri:** the headers of Console say that the session is open ([3100d12](https://github.com/ectobase/ectobase/commit/3100d12c0ad0075a301d42d93147d2294a18c088))
* let a VM name its exact volumes, and keep deleted ones until it lets go ([#69](https://github.com/ectobase/ectobase/issues/69)) ([ec6527b](https://github.com/ectobase/ectobase/commit/ec6527b8c2e05d026826554ca0480fc5aedfbb25))
* **lifecycle:** have a live move wait for a disk that comes to the guest ([36244dd](https://github.com/ectobase/ectobase/commit/36244ddad0a63fb7067c325481aceb8660f9594e))
* limit the volumes of a VM that moves live, and say what cannot ([0f31e5d](https://github.com/ectobase/ectobase/commit/0f31e5d2456dff9b569e13a129a9f57a29565c4e))
* **networkprovider:** say what an attachment waits for ([c0d431e](https://github.com/ectobase/ectobase/commit/c0d431e62076c9a3bd3ca9e489341e442f4e12c0))
* **networkprovider:** serve 16 grants at once ([58fb83e](https://github.com/ectobase/ectobase/commit/58fb83e439a9233c307a479ed37e812f4391bbc4))
* **nix:** run tests with several machines in VMs or in containers ([cfb8cd6](https://github.com/ectobase/ectobase/commit/cfb8cd62003f64244b07b982f358d4755b02db0f))
* show on the Machine which disks its VM has ([4cd3f20](https://github.com/ectobase/ectobase/commit/4cd3f20391fb19ec1723230d6a21dc7b1e0fd9ec))
* **sim:** ectoctl-sim up --kubeconfig adds contexts ([7eabd96](https://github.com/ectobase/ectobase/commit/7eabd96f7ff4bc6f39bb6c7f837a214e9fff50cf))
* **sim:** name the simulator ectoctl-sim ([dad6644](https://github.com/ectobase/ectobase/commit/dad66443921a1372dd0a98fad75a1496899aaf99))
* **status:** show when a guest may have missed a device ([#102](https://github.com/ectobase/ectobase/issues/102)) ([10e3e84](https://github.com/ectobase/ectobase/commit/10e3e84e685f2edd02a702b3933a6301a9ff3ad6))
* **vmtest:** VMTEST_DIR names the directory of the machines ([4dedc7b](https://github.com/ectobase/ectobase/commit/4dedc7be0d62ec11f3064b150f0d3e5bea93d848))


### Bug Fixes

* bound the wait before a failed call to another system is repeated ([a4bb70e](https://github.com/ectobase/ectobase/commit/a4bb70ee3a41e7f76113c79ca66b153351680462))
* **broker:** list a host before central hears of a machine on it ([d47fefe](https://github.com/ectobase/ectobase/commit/d47fefe3adf236f0b6a8063cf9a4dfe77545626a))
* **cellagent:** activate only the assignment whose grants were checked ([#85](https://github.com/ectobase/ectobase/issues/85)) ([fcd1eb0](https://github.com/ectobase/ectobase/commit/fcd1eb0969843201cf33de59e9b32592d6a7d204))
* **cellagent:** confirm a grant copy is obsolete before replacing it ([#63](https://github.com/ectobase/ectobase/issues/63)) ([18b30cc](https://github.com/ectobase/ectobase/commit/18b30ccb9d5450c207ce8fa48f803acb4c3ba255))
* **cellagent:** deliver only the grants of the named assignment ([#62](https://github.com/ectobase/ectobase/issues/62)) ([b000cd1](https://github.com/ectobase/ectobase/commit/b000cd1929366441f7053b0ce274bf4832d25b82))
* **cell:** have a live move wait for a disk that leaves the guest ([6bdbaf3](https://github.com/ectobase/ectobase/commit/6bdbaf3f7c39fa8569773c08509ad6770939a4ad))
* **celllifecycle:** give up a drain reservation when the guest pauses ([#84](https://github.com/ectobase/ectobase/issues/84)) ([9b6c4cf](https://github.com/ectobase/ectobase/commit/9b6c4cf94354d5cb262b1db0e2abbbc14b466987))
* **chart:** require TLS for external etcd connections ([#108](https://github.com/ectobase/ectobase/issues/108)) ([664577f](https://github.com/ectobase/ectobase/commit/664577f76d89bef664fb1101507d599ab8a6f428))
* **computelet:** count a held NIC once before the VM starts ([#64](https://github.com/ectobase/ectobase/issues/64)) ([7f03ee7](https://github.com/ectobase/ectobase/commit/7f03ee72243db67ff8bd0155d4ad92d91bf17fb1))
* **computelet:** do not take silence of a plugin for "no safe retry" ([#117](https://github.com/ectobase/ectobase/issues/117)) ([8ed8047](https://github.com/ectobase/ectobase/commit/8ed80478f5b980b1e57d8d956a1f5e332c361c18))
* **computelet:** keep the trouble of a disk that comes or goes with that disk ([b56caa0](https://github.com/ectobase/ectobase/commit/b56caa05ca2d84cc2183b113264ffed8e6249f05))
* **computelet:** withhold guest user data in errors from the runtime ([#43](https://github.com/ectobase/ectobase/issues/43)) ([72d8cdc](https://github.com/ectobase/ectobase/commit/72d8cdc4f294d7383ba8060dcb686327e09bc31c)), refs [#20](https://github.com/ectobase/ectobase/issues/20)
* **compute:** reject resources a host cannot offer in MachineClass ([#51](https://github.com/ectobase/ectobase/issues/51)) ([ed7e9d3](https://github.com/ectobase/ectobase/commit/ed7e9d3174036f360b9c94aadf44a0d6625429ae))
* **compute:** track Machine generations across spec changes ([#58](https://github.com/ectobase/ectobase/issues/58)) ([8735297](https://github.com/ectobase/ectobase/commit/873529789fb9b2c54117bf9be3562b7d05362663))
* **console:** what was typed last reaches the VM when the user leaves ([85a16dc](https://github.com/ectobase/ectobase/commit/85a16dc6cc2781fab9cc6805c11bb97209eaa84a))
* **docs:** show a code block of a comment without its tab ([8ebd017](https://github.com/ectobase/ectobase/commit/8ebd017b4bc2d9e27a45861a65ee543cb90ecc72))
* **ectoctl:** console waits between two runs at a cell as well ([fc0c0c1](https://github.com/ectobase/ectobase/commit/fc0c0c1cac1084f9d549e8350f19acfed66fe4ac))
* **ectoctl:** leave the console on a normal session close ([#101](https://github.com/ectobase/ectobase/issues/101)) ([4d3d6fe](https://github.com/ectobase/ectobase/commit/4d3d6fe6af4102e5882a641508ddae41d77ab83e))
* **ectoctl:** separate stale drain requests from current work ([#57](https://github.com/ectobase/ectobase/issues/57)) ([403ed9c](https://github.com/ectobase/ectobase/commit/403ed9c0f3c65f4e5e6bccc3da2e0ab040b59ba6))
* **eri:** keep a simulated live move on the same Machine ([#75](https://github.com/ectobase/ectobase/issues/75)) ([d0b225f](https://github.com/ectobase/ectobase/commit/d0b225f00a98f3cd3934d9d5ae1a67fd475b73e7))
* **eri:** preserve a linked transfer when the target prepares again ([#54](https://github.com/ectobase/ectobase/issues/54)) ([34d5993](https://github.com/ectobase/ectobase/commit/34d5993d12b310da073c13b373b11ce526b53c9e))
* **eri:** refuse simulated migrations with different user data ([#53](https://github.com/ectobase/ectobase/issues/53)) ([8af802d](https://github.com/ectobase/ectobase/commit/8af802d2c5d70aece41246ce1ba3d5d46983fd57))
* **hack:** find a cell's apiservers in the Kubernetes they run in when a certificate is retired ([a348d1f](https://github.com/ectobase/ectobase/commit/a348d1fb3c38b11caeafa075fda1f8abbab20567))
* hand over the disks of a live move at once, and keep controllers alive without their API server ([#65](https://github.com/ectobase/ectobase/issues/65)) ([6e16ed2](https://github.com/ectobase/ectobase/commit/6e16ed2f88c4d5e9434dcf50022d61a7a652b9dd))
* **instance:** release volumes only for the current machine ([#31](https://github.com/ectobase/ectobase/issues/31)) ([c329849](https://github.com/ectobase/ectobase/commit/c3298491790b9c4f9e54713b3ebd63f2058891c0)), refs [#24](https://github.com/ectobase/ectobase/issues/24)
* **lifecycle:** avoid waiting for a missing migration group ([#33](https://github.com/ectobase/ectobase/issues/33)) ([a3f7ea3](https://github.com/ectobase/ectobase/commit/a3f7ea3337c158d61bb065f8780c8f0a779e1800))
* **migration:** let every class fall back to an offline move ([#94](https://github.com/ectobase/ectobase/issues/94)) ([f874cbb](https://github.com/ectobase/ectobase/commit/f874cbbc71552e03c5ecd3e0f25cdc22a5dc5062))
* **nix:** never run a udevd in the containers of a test ([7048480](https://github.com/ectobase/ectobase/commit/70484800d99a05d6e99fe0875ee9d3c27c92830a))
* **nix:** pass the variables of a test to its containers on a runner ([759b039](https://github.com/ectobase/ectobase/commit/759b039112afe90748dec180d66cbb2c706c6c1f))
* **nix:** start the containers of a test with the kernel's network defaults ([a5ad07c](https://github.com/ectobase/ectobase/commit/a5ad07c15946ebb9dbdd8f8d314fd7b390c3f8fa))
* **nix:** take a module in the kernel itself as there ([e0ea7b3](https://github.com/ectobase/ectobase/commit/e0ea7b397c80664a4180d4856e1d23f1e59d1347))
* **nix:** write the log of a test in containers to a file ([6f18885](https://github.com/ectobase/ectobase/commit/6f18885d79520e03f344fc20a12631cb61188580))
* **providers:** retry central's Fences within the resync interval ([5c0f40b](https://github.com/ectobase/ectobase/commit/5c0f40bc301853f85af112082cc2a2583aae9145))
* **sim:** isolate the trust test's migration observers ([#34](https://github.com/ectobase/ectobase/issues/34)) ([712f0d0](https://github.com/ectobase/ectobase/commit/712f0d059c4c84dcffb9718212efb345e36c7338)), refs [#32](https://github.com/ectobase/ectobase/issues/32)
* **sim:** keep watching for transient fences after central restarts ([#48](https://github.com/ectobase/ectobase/issues/48)) ([5e5c979](https://github.com/ectobase/ectobase/commit/5e5c979687b223db96e08a3e9567d9ea38a172fd))
* **vmtest:** stop the machines of a driver that ended early ([792c42e](https://github.com/ectobase/ectobase/commit/792c42e905c4de3570ac0aaf8a131daef5b76111))


### Performance Improvements

* **cell-agent:** skip writes for unchanged attachment grants ([#27](https://github.com/ectobase/ectobase/issues/27)) ([014bded](https://github.com/ectobase/ectobase/commit/014bded3023815b5af6ff979d6c45c5085c39440)), refs [#24](https://github.com/ectobase/ectobase/issues/24)
* **computelet:** allow more API requests on hosts with many disks ([#30](https://github.com/ectobase/ectobase/issues/30)) ([0febe27](https://github.com/ectobase/ectobase/commit/0febe27cd306af4dfa831bcfb391c6ecdc60ba2b)), refs [#24](https://github.com/ectobase/ectobase/issues/24)
* **computelet:** avoid restaging unchanged disks on running guests ([#45](https://github.com/ectobase/ectobase/issues/45)) ([1c59444](https://github.com/ectobase/ectobase/commit/1c59444dbcdb3baa16008302c221cfa236e6b95a))
* **controllers:** give VM starts a turn before disk changes ([#73](https://github.com/ectobase/ectobase/issues/73)) ([06860b0](https://github.com/ectobase/ectobase/commit/06860b00bd045aa2fc347570049e18665268c3ff))
* **instance:** read many active disk grants in one list ([#95](https://github.com/ectobase/ectobase/issues/95)) ([5583e1a](https://github.com/ectobase/ectobase/commit/5583e1a167fb4afcd2df9400462593c93ae9e3ba))
* **instance:** read the disks of one machine concurrently ([#29](https://github.com/ectobase/ectobase/issues/29)) ([cbb5c47](https://github.com/ectobase/ectobase/commit/cbb5c47545aa30176b050b4fe64b6392ed44b1a4)), refs [#24](https://github.com/ectobase/ectobase/issues/24)
* **instance:** reconcile independent machines with four workers ([#39](https://github.com/ectobase/ectobase/issues/39)) ([aedf1be](https://github.com/ectobase/ectobase/commit/aedf1be8ee66f4ef57e9aaacdbaf4af9fbdf1462)), refs [#24](https://github.com/ectobase/ectobase/issues/24)
* **instance:** run no pass because only the disks in a status changed ([b298252](https://github.com/ectobase/ectobase/commit/b2982523d3d25622faf2d2b852912c7b07b85e43))
* **instance:** skip repeat grant reads during an unchanged release ([#49](https://github.com/ectobase/ectobase/issues/49)) ([f00e121](https://github.com/ectobase/ectobase/commit/f00e121ea04f7a953108a29ee9376ff42832b4de)), refs [#24](https://github.com/ectobase/ectobase/issues/24)
* **volumeprovider:** refresh healthy disk grants less often ([#36](https://github.com/ectobase/ectobase/issues/36)) ([0731c3f](https://github.com/ectobase/ectobase/commit/0731c3fae7779e9dca23c6ae193f125dcbf8b9c0)), refs [#24](https://github.com/ectobase/ectobase/issues/24)


### Dependencies

* update module go.opentelemetry.io/otel/exporters/otlp/otlptrace to v1.48.0 [security] ([#105](https://github.com/ectobase/ectobase/issues/105)) ([9d5723a](https://github.com/ectobase/ectobase/commit/9d5723aa5566ac98ea3118fb77f2863bba3178dd))
* update module go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc to v1.48.0 [security] ([#106](https://github.com/ectobase/ectobase/issues/106)) ([3a44096](https://github.com/ectobase/ectobase/commit/3a44096e1bff6c2dad90bc485ee4dee3576661f4))
* update nixpkgs and golang.org/x/net ([a7d3cc4](https://github.com/ectobase/ectobase/commit/a7d3cc4f2ab6afe00c447d14f870c2e5e7998bc7))
* update the go modules ([#15](https://github.com/ectobase/ectobase/issues/15)) ([ece1f4b](https://github.com/ectobase/ectobase/commit/ece1f4bcd01c2f2f6adc9b347ad455badd3b0f7f))


### Code Refactoring

* name the broker ectobase-cell-agent ([7251235](https://github.com/ectobase/ectobase/commit/7251235d605990f58581ce82aa6396b6b6dbedee))
