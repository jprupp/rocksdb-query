{
  description = "rocksdb-query built with Nix, for its tests and documentation";

  # The binary cache of the project (haskoin-store's docs/nix.md, "The binary
  # cache for development"). Nix reads it only from the flake itself.
  nixConfig = {
    extra-substituters = [ "https://packages.haskoin.com/nix" ];
    extra-trusted-public-keys = [ "packages.haskoin.com-1:CAHD+6SfMfX9ecXXerqQDPUqBn/xLzjcTqecq9eI/eg=" ];
  };

  inputs = {
    # the nixpkgs of haskoin-store's flake, so that both share their builds
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.11";
    # lib.haskellFlake, which makes the outputs
    tools.url = "github:jprupp/tools";
  };

  outputs = { self, nixpkgs, tools }: tools.lib.haskellFlake {
    inherit nixpkgs;
    name = "rocksdb-query";
    root = ./.;
    library = [ ./src ];
    tests = [ ./test ];
    perSystem = pkgs: {
      overlay = final: prev: {
        # nixpkgs has 2.3.0; rocksdb-query needs >= 2.8.0 (its bounds), so this release from Hackage
        rocksdb-haskell-jprupp = final.callHackageDirect {
          pkg = "rocksdb-haskell-jprupp";
          ver = "2.8.1";
          sha256 = "sha256-nJSUTBRnpUCUoESBUfMzT3HJrWQdaaMGawin3PdrzZI=";
        } { };
      };
    };
  };
}
