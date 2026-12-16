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
      in
      {
        # The binaries and their images (nix/packages.nix), x86_64-linux
        # only, tagged with the revision; a dirty tree's ends in -dirty.
        packages = lib.optionalAttrs (system == "x86_64-linux") (import ./nix/packages.nix {
          inherit pkgs;
          rev = self.shortRev or self.dirtyShortRev or "unknown";
        });

        devShells.default = pkgs.mkShell {
          packages = with pkgs; [
            go
            golangci-lint
            gnumake
            git
            kubectl
            kind
            buf
            protoc-gen-go
            protoc-gen-go-grpc
          ];
        };
      });
}
