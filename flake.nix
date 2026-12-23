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
    # TEMPORARY: rocksdb-haskell-jprupp 3.0.0, from its master. At its
    # release, take it from Hackage again.
    rocksdb-haskell = {
      url = "github:jprupp/rocksdb-haskell/2b475887a9b7224ac4cfdc46ec2c26b0b33dae31";
      flake = false;
    };
    # from its master, until its release
    bytewise = {
      url = "github:jprupp/bytewise/fe45fa16a74f89222ec010f3986bed4ff486966f";
      flake = false;
    };
  };

  outputs = { self, nixpkgs, tools, rocksdb-haskell, bytewise }: tools.lib.haskellFlake {
    inherit nixpkgs;
    name = "rocksdb-query";
    root = ./.;
    library = [ ./src ];
    tests = [ ./test ];
    perSystem = pkgs: {
      overlay = final: prev: {
        # nixpkgs has 2.3.0; rocksdb-query needs 3.0.0
        rocksdb-haskell-jprupp = final.callCabal2nix "rocksdb-haskell-jprupp" rocksdb-haskell { };
        bytewise = final.callCabal2nix "bytewise" bytewise { };
      };
    };
  };
}
