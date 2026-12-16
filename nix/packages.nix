# The binaries and their images (dockerTools). rev tags the images.
{ pkgs, rev }:
let
  lib = pkgs.lib;
  binaries = [
    "ectobase-apiserver"
    "ectobase-controller-manager"
    "ectobase-broker"
    "ectobase-poollet"
    "ectobase-volumepoollet"
    "ectobase-networkpoollet"
  ];
  # Components that run as root: the poollet dials the providers' sockets,
  # which are root's (mode 0600).
  root = [ "ectobase-poollet" ];
  ectobase = pkgs.buildGoModule {
    pname = "ectobase";
    version = rev;
    src = lib.cleanSource ../.;
    vendorHash = lib.fileContents ./vendor-hash;
    # One name at every revision: the modules are fetched again only when
    # go.mod or go.sum change.
    overrideModAttrs = _: { name = "ectobase-go-modules"; };
    subPackages = map (b: "cmd/${b}") binaries;
    env.CGO_ENABLED = "0";
    ldflags = [ "-s" "-w" ];
    # make test runs the tests (envtest); the sandbox has no apiserver.
    doCheck = false;
  };
  # One binary per package, so that an image holds only its own.
  bin = name: pkgs.runCommand name { meta.mainProgram = name; } ''
    install -Dm755 ${ectobase}/bin/${name} $out/bin/${name}
  '';
  image = name: pkgs.dockerTools.buildLayeredImage {
    name = "ghcr.io/ectobase/${name}";
    tag = rev;
    contents = [ pkgs.cacert ];
    config = {
      Entrypoint = [ "${bin name}/bin/${name}" ];
      User = if builtins.elem name root then "0:0" else "65532:65532";
      Env = [ "SSL_CERT_FILE=/etc/ssl/certs/ca-bundle.crt" ];
    };
  };
in
lib.genAttrs binaries bin
// lib.listToAttrs (map (b: lib.nameValuePair "image-${b}" (image b)) binaries)
// {
  inherit ectobase;
  # The chart's etcd (etcd.enabled).
  image-ectobase-etcd = pkgs.dockerTools.buildLayeredImage {
    name = "ghcr.io/ectobase/ectobase-etcd";
    tag = rev;
    config = {
      Entrypoint = [ "${pkgs.etcd}/bin/etcd" ];
      User = "65532:65532";
    };
  };
}
