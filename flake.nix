{
  description = "ectobase core development environment";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils, ... }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = import nixpkgs { inherit system; };
        lib = pkgs.lib;
        k8sSchemas = pkgs.callPackage ./nix/k8s-schemas.nix { };
      in
      {
        # The binaries and their images (nix/packages.nix), x86_64-linux
        # only, tagged with the revision; a dirty tree's ends in -dirty.
        packages = lib.optionalAttrs (system == "x86_64-linux") (import ./nix/packages.nix {
          inherit pkgs;
          rev = self.shortRev or self.dirtyShortRev or "unknown";
        });

        checks.chart = pkgs.callPackage ./nix/chart-check.nix {
          inherit k8sSchemas;
          src = lib.cleanSource ./.;
          chart = "deploy/helm/ectobase";
          namespace = "ectobase-system";
          golden = "central pool";
        };

        devShells.default = pkgs.mkShell {
          packages = with pkgs; [
            go
            golangci-lint
            gnumake
            git
            kubectl
            kind
            kubernetes-helm
            kubeconform
            buf
            protoc-gen-go
            protoc-gen-go-grpc
            tlaplus18 # TLC for make models (models/tla)
          ];
          # hack/test-chart.sh validates against these.
          ECTOBASE_K8S_SCHEMAS = k8sSchemas;
        };

        # The protocol models alone (make models, CI): TLC, pinned by flake.lock.
        devShells.models = pkgs.mkShell {
          packages = with pkgs; [ tlaplus18 gnumake ];
        };
      });
}
