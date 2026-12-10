{
  description = "airflow-exporter: dev shells and e2e tests for every supported Airflow version";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
        lib = pkgs.lib;

        # Single source of truth for supported versions (also read by CI).
        matrix = builtins.fromJSON (builtins.readFile ./ci/matrix.json);

        # Tooling only; Python and Airflow come from uv (managed Pythons +
        # Airflow constraint files), see ci/af.sh.
        tools = with pkgs; [ uv jq git jujutsu procps util-linux postgresql ];

        af = pkgs.writeShellApplication {
          name = "af";
          runtimeInputs = tools;
          text = ''exec bash ${./ci/af.sh} "$@"'';
        };

        # `nix run .#<name> -- args` → `af.sh <cmd> args`
        mkApp = cmd: {
          type = "app";
          program = lib.getExe (pkgs.writeShellApplication {
            name = "af-${cmd}";
            runtimeInputs = [ af ];
            text = ''exec af ${cmd} "$@"'';
          });
        };

        mkAirflowShell = row: pkgs.mkShell {
          packages = tools ++ [ af ];
          shellHook = ''
            eval "$(af env ${row.airflow} ${row.python})"
            echo "airflow-exporter dev shell: Airflow $AF_VERSION, AIRFLOW_HOME=$AIRFLOW_HOME" >&2
          '';
        };

        shellName = row: "af-" + builtins.replaceStrings [ "." ] [ "_" ] row.airflow;
      in
      {
        packages.default = af;

        apps = {
          default = mkApp "e2e-all";
          e2e = mkApp "e2e";
          e2e-all = mkApp "e2e-all";
          shell = mkApp "shell";
        };

        devShells =
          builtins.listToAttrs (map (row: { name = shellName row; value = mkAirflowShell row; }) matrix)
          // {
            default = mkAirflowShell (lib.last matrix);
            # Tools only, no Airflow venv.
            bare = pkgs.mkShell { packages = tools ++ [ af ]; };
          };

        formatter = pkgs.nixpkgs-fmt;
      });
}
