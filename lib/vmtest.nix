# Tests with several machines: hosts with a systemd and a network of their own, and VMs on them. A test
# is one of the NixOS test framework. mkTest makes it run in two ways, from the same machines and the
# same script: with VMs as its machines, or with containers. docs/contribute/vm-tests.md describes it.
let
  # Which way a test runs, in its log.
  say = name: way: ''
    echo ">> ${name}: the machines are ${way}; $(sed -n 's/^model name.*: //p;T;q' /proc/cpuinfo), Linux $(uname -r)"
  '';

  common = {
    networking.firewall.enable = false;
    documentation.enable = false;
  };

  vm = { lib, ... }: {
    virtualisation.cores = lib.mkDefault 2;
    boot.kernelModules = [ "kvm-amd" "kvm-intel" ];
  };

  # A container that is root on the kernel of the machine it runs on, with all its devices.
  container = { lib, pkgs, ... }: {
    options.virtualisation = lib.genAttrs [ "cores" "memorySize" ] (_: lib.mkOption {
      type = lib.types.int;
      description = "What the VM has. The containers share what there is.";
    }) // {
      # A scope for each container. With --keep-unit they share the cgroups of the driver: the systemd
      # of one then finds the processes of the other in its units.
      systemd-nspawn.options = lib.mkOption { apply = lib.remove "--keep-unit"; };
    };
    config = {
      virtualisation.systemd-nspawn.options = [
        "--capability=all"
        # What the default filter denies: the keys of krbd.
        "--system-call-filter=@keyring"
        # The scope allows a few devices only.
        "--property=DeviceAllow="
        "--property=DevicePolicy=auto"
        # For a unit that runs modprobe.
        "--bind-ro=/lib/modules"
      ];
      # systemd-nspawn shows a part of /sys, read-only, and a /dev of its own. krbd maps an image by
      # writing to /sys, and devices come and go.
      systemd.services.kernel-filesystems = {
        wantedBy = [ "sysinit.target" ];
        before = [ "sysinit.target" ];
        unitConfig.DefaultDependencies = false;
        path = [ pkgs.util-linux ];
        serviceConfig = { Type = "oneshot"; RemainAfterExit = true; };
        script = ''
          mkdir -p /run/kernel/sys /run/kernel/dev
          cd /run/kernel
          mount -t sysfs sysfs sys
          mount -o remount,rw sys
          mount -t debugfs debugfs sys/kernel/debug
          mount -t tracefs tracefs sys/kernel/tracing
          mount --bind /sys/fs/cgroup sys/fs/cgroup
          mount -t devtmpfs devtmpfs dev
          for d in pts shm mqueue; do mkdir -p dev/$d; mount --bind /dev/$d dev/$d; done
          mount --bind /dev/console dev/console
          mount --rbind sys /sys
          mount --rbind dev /dev
        '';
      };
      # The devices belong to the udevd of the machine. A container would start systemd's own udevd
      # when /sys is writable in time, and one that starts now and then hides what depends on it.
      services.udev.enable = false;
      systemd.suppressedSystemUnits = [
        "systemd-udevd.service"
        "systemd-udevd-control.socket"
        "systemd-udevd-kernel.socket"
        "systemd-udevd-varlink.socket"
      ];
      # A VM has a default route, and kube-apiserver takes its address from there.
      networking.defaultGateway = { address = "192.168.1.254"; interface = "eth1"; };
    };
  };
in
{
  # The arguments are those of pkgs.testers.runNixOSTest, but for:
  #   machines  a NixOS module for each machine, in place of nodes and containers. It sets
  #             virtualisation.memorySize and diskSize, and names in boot.kernelModules what it needs.
  #   needsVMs  why the test cannot have containers as its machines. Then it has none.
  # The result is that of runNixOSTest with VMs, and two more programs, which `vmtest` runs:
  #   inContainers      runs the test with containers, as root of a machine that is thrown away
  #   inContainersInVM  a VM that does so
  mkTest = args@{ pkgs, name, machines, needsVMs ? null, ... }:
    let
      inherit (pkgs) lib;
      test = kind: profile: pkgs.testers.runNixOSTest (removeAttrs args [ "pkgs" "machines" "needsVMs" ] // {
        ${kind} = lib.mapAttrs (_: machine: { imports = [ common profile machine ]; }) machines;
      });
      vms = test "nodes" vm;
      containers = test "containers" container;

      inContainers = pkgs.writeShellApplication {
        name = "vmtest-in-containers";
        # modprobe is the machine's.
        text = ''
          ${say name "containers"}
          modules=(${toString (lib.unique ([ "bridge" "veth" "tun" ] ++ lib.concatMap (m: m.boot.kernelModules) (lib.attrValues containers.containers)))})
          missing=()
          for m in "''${modules[@]}"; do modprobe --dry-run --quiet "$m" || missing+=("$m"); done
          if [ ''${#missing[@]} != 0 ]; then
            echo ">> not in the kernel's basic package: ''${missing[*]}"
            apt-get update --quiet=2
            DEBIAN_FRONTEND=noninteractive apt-get install --yes --quiet=2 "linux-modules-extra-$(uname -r)"
          fi
          modprobe --all "''${modules[@]}"
          # Each container has a systemd, and the default is 128.
          sysctl --quiet fs.inotify.max_user_instances=8192
          # A network namespace begins with the settings that the machine has now, and Docker has made it
          # a router. With 2 it begins with the defaults of the kernel, as a VM does.
          sysctl --quiet net.core.devconf_inherit_init_net=2
          # The bridge between the containers is the machine's, and Docker drops what the machine
          # forwards. The containers have a setting of their own.
          if [ -e /proc/sys/net/bridge ]; then
            sysctl --quiet net.bridge.bridge-nf-call-iptables=0 net.bridge.bridge-nf-call-ip6tables=0
          fi
          state=$(mktemp -d "''${VMTEST_DIR:-/tmp}/vmt.XXXX")
          # On a hosted runner the error output is a pipe that some program has made non-blocking. A long
          # text does not fit into it when the reader is slow, and the driver ends with an error. A file
          # takes everything.
          XDG_RUNTIME_DIR=$state ${containers.driver}/bin/nixos-test-driver -o "$state" > "$state/log" 2>&1 &
          tail --pid=$! --lines=+1 --follow "$state/log"
          wait $!
        '';
      };

      sum = option: lib.foldl' (n: m: n + m.virtualisation.${option}) 0 (lib.attrValues vms.nodes);
      inContainersInVM = (pkgs.testers.runNixOSTest {
        name = "${name}-in-containers";
        nodes.runner = {
          imports = [ common vm ];
          virtualisation = lib.genAttrs [ "cores" "memorySize" "diskSize" ] sum // { vlans = [ ]; };
          # Docker does this on a hosted runner.
          boot.kernel.sysctl."net.ipv4.ip_forward" = 1;
          # Where modprobe looks on other systems.
          systemd.tmpfiles.rules = [ "L+ /lib/modules - - - - /run/booted-system/kernel-modules/lib/modules" ];
          environment.systemPackages = [ inContainers ];
        };
        testScript = builtins.readFile ./vmtest-runner.py;
      }).driver;
    in
    vms // lib.mapAttrs (_: program: lib.throwIf (needsVMs != null) "${name} runs with VMs only: ${needsVMs}" program) {
      inherit inContainers inContainersInVM;
    };

  # `vmtest NAME [FLAG...]` runs the test .#checks.<system>.NAME of the current directory; the flags are
  # for nix build. The script of the test sees the variables ECTOBASE_VMTEST_*.
  # VMTEST_MACHINES says what the machines are: containers (on a hosted runner of GitHub) or vms
  # (anywhere else). Containers are root on the kernel under them, and leave modules, devices and files
  # there. So only a hosted runner has them, and any other machine gets a VM around them.
  # VMTEST_DIR is the directory for the disks of the machines, /tmp by default.
  program = { pkgs }: pkgs.writeShellApplication {
    name = "vmtest";
    text = ''
      name=''${1:?vmtest NAME [FLAG...]}
      shift
      build() { nix build --no-link --print-out-paths "''${@:2}" ".#checks.${pkgs.stdenv.hostPlatform.system}.$name.$1"; }
      # Where the state of the machines goes, with their disks. The path of a socket in it has at most 108
      # bytes, so a long one fails late, and TMPDIR is often long.
      dir=$(realpath -e -- "''${VMTEST_DIR:-/tmp}")
      if [ ! -d "$dir" ] || [ ''${#dir} -gt 50 ]; then
        echo "VMTEST_DIR has to be a directory with at most 50 characters, not $dir" >&2
        exit 2
      fi
      hosted=; default=vms
      if [ "''${RUNNER_ENVIRONMENT:-}" = github-hosted ]; then hosted=1; default=containers; fi
      case ''${VMTEST_MACHINES:-$default} in
        vms)
          driver=$(build driver "$@")
          ${say "$name" "VMs"}
          ;;
        containers)
          if [ -n "$hosted" ]; then
            program=$(build inContainers "$@")
            variables=()
            for v in "''${!ECTOBASE_VMTEST_@}"; do variables+=("$v=''${!v}"); done
            exec sudo env VMTEST_DIR="$dir" "''${variables[@]}" "$program/bin/vmtest-in-containers"
          fi
          driver=$(build inContainersInVM "$@")
          ${say "$name" "containers in a VM"}
          ;;
        *)
          echo "VMTEST_MACHINES is vms or containers, not $VMTEST_MACHINES" >&2
          exit 2
          ;;
      esac
      # One for each run: two that share it hang.
      state=$(mktemp -d "$dir/vmt.XXXX")
      # A driver that ends early leaves its machines running. They work below the state directory.
      finish() {
        for process in /proc/[0-9]*; do
          case $(readlink "$process/cwd" 2>/dev/null) in
            "$state"/*) kill "''${process#/proc/}" 2>/dev/null || true ;;
          esac
        done
        rm -rf "$state"
      }
      trap finish EXIT
      XDG_RUNTIME_DIR=$state "$driver/bin/nixos-test-driver" -o "$state"
    '';
  };
}
