{self, ...}: {
  perSystem = {
    inputs',
    lib,
    pkgs,
    ...
  }: {
    packages.default = (pkgs.buildGoModule.override {go = inputs'.devtools.packages.go;}) {
      pname = "fsd";
      version = "0-unstable-${self.lastModifiedDate or "0"}";

      src = lib.fileset.toSource {
        root = ../.;
        fileset = lib.fileset.difference (lib.fileset.gitTracked ../.) (
          lib.fileset.unions [
            ../flake.nix
            ../flake.lock
            ../nix
          ]
        );
      };

      vendorHash = "sha256-PcuIT94kjLdfk5aGxLgJd5511cftjm3dnVuQEGlAoFg=";

      env.CGO_ENABLED = 0;

      doCheck = true;

      meta = {
        description = "File system delta - native low overhead file watcher library";
        homepage = "https://github.com/stubbedev/fsd";
        license = lib.licenses.mit;
        platforms = lib.platforms.unix;
      };
    };
  };
}
