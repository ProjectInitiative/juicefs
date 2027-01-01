{
  description = "JuiceFS (gcache fork) — package, devShell, and multi-VM NixOS integration test";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs =
    { self, nixpkgs }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f (import nixpkgs { inherit system; }));
    in
    {
      packages = forAllSystems (
        pkgs:
        let
          juicefs = pkgs.buildGoModule {
            pname = "juicefs";
            version = "0-gcache-rdma";
            src = pkgs.lib.cleanSource ./.;
            # Update via `nix build .#juicefs` if go.mod/go.sum changes.
            vendorHash = "sha256-pOMkPe3BJ5MeW4zMNXU4g8gnqjUARR+82zU3O4e587g=";
            subPackages = [ "." ];
            tags = [ "rdma" ];
            env.CGO_ENABLED = "1";
            nativeBuildInputs = [ pkgs.pkg-config ];
            buildInputs = [
              pkgs.rdma-core
              pkgs.fuse3
            ];
            doCheck = false;
            postInstall = ''
              ln -s "$out/bin/juicefs" "$out/bin/mount.juicefs"
            '';
            meta = with pkgs.lib; {
              description = "POSIX file system built on top of Redis/SQL and S3 (gcache + RDMA fork)";
              license = licenses.asl20;
              platforms = platforms.linux;
              mainProgram = "juicefs";
            };
          };
        in
        {
          inherit juicefs;
          default = juicefs;
        }
      );

      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [
            go
            gcc
            pkg-config
            rdma-core
            fuse3
            postgresql
            garage_2
            awscli2
            curl
            jq
            python3
            bash
          ];
        };
      });

      checks = forAllSystems (
        pkgs:
        let
          juicefs = self.packages.${pkgs.stdenv.hostPlatform.system}.juicefs;
        in
        {
          gcache-vm-integration = import ./nix/tests/gcache-vm-integration.nix {
            inherit pkgs juicefs;
          };
        }
      );

      formatter = forAllSystems (pkgs: pkgs.nixfmt);
    };
}
