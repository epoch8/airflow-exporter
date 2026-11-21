{
  description = "airflow-exporter: dev shells and e2e tests for every supported Airflow version";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs =
    { nixpkgs, ... }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];
      eachSystem = nixpkgs.lib.genAttrs systems;

      # Single source of truth for supported versions (also read by CI).
      matrix = builtins.fromJSON (builtins.readFile ./ci/matrix.json);

      perSystem = eachSystem (
        system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
          lib = pkgs.lib;

          # Runtime tools required by ci/af.sh. Python and Airflow come from uv
          # (managed Pythons + Airflow constraint files), see ci/af.sh.
          afTools = with pkgs; [
            bash
            coreutils
            gnused
            uv
            jq
            git
            procps
            util-linux
            postgresql
          ];

          # Extra interactive tools for local dev shells (not pulled into CI).
          devTools = with pkgs; [ jujutsu ];

          af = pkgs.writeShellApplication {
            name = "af";
            runtimeInputs = afTools;
            text = ''exec ${lib.getExe pkgs.bash} ${./ci/af.sh} "$@"'';
          };

          # `nix run .#<name> -- args` → `af.sh <cmd> args`
          mkApp = cmd: description: {
            type = "app";
            program = lib.getExe (
              pkgs.writeShellApplication {
                name = "af-${cmd}";
                runtimeInputs = [ af ];
                text = ''exec af ${cmd} "$@"'';
              }
            );
            meta.description = description;
          };

          mkAirflowShell =
            row:
            pkgs.mkShellNoCC {
              packages = afTools ++ devTools ++ [ af ];
              shellHook = ''
                if af_env=$(af env ${row.airflow} ${row.python}); then
                  eval "$af_env"
                  echo "airflow-exporter dev shell: Airflow $AF_VERSION, AIRFLOW_HOME=$AIRFLOW_HOME" >&2
                else
                  echo "error: failed to initialise Airflow ${row.airflow} dev environment" >&2
                  false
                fi
              '';
            };

          shellName = row: "af-" + builtins.replaceStrings [ "." ] [ "_" ] row.airflow;
        in
        {
          packages.default = af;

          apps = {
            default = mkApp "e2e-all" "Run end-to-end tests across every Airflow version in ci/matrix.json";
            e2e = mkApp "e2e" "Run end-to-end test for one Airflow version";
            e2e-all = mkApp "e2e-all" "Run end-to-end tests across every Airflow version in ci/matrix.json";
            shell = mkApp "shell" "Start a shell for an arbitrary Airflow/Python version";
          };

          devShells =
            builtins.listToAttrs (
              map (row: {
                name = shellName row;
                value = mkAirflowShell row;
              }) matrix
            )
            // {
              # Assumes ci/matrix.json is ordered oldest -> newest.
              default = mkAirflowShell (lib.last matrix);
              # Tools only, no Airflow venv.
              bare = pkgs.mkShellNoCC { packages = afTools ++ devTools ++ [ af ]; };
            };

          checks = {
            shellcheck =
              pkgs.runCommand "check-shellcheck"
                {
                  nativeBuildInputs = [ pkgs.shellcheck ];
                }
                ''
                  shellcheck ${./ci/af.sh}
                  touch $out
                '';

            matrix =
              pkgs.runCommand "check-matrix"
                {
                  nativeBuildInputs = [ pkgs.jq ];
                }
                ''
                  jq -e 'type == "array" and length > 0 and all(.airflow | type == "string") and all(.python | type == "string")' ${./ci/matrix.json} >/dev/null
                  touch $out
                '';

            format =
              pkgs.runCommand "check-format"
                {
                  nativeBuildInputs = [ pkgs.nixfmt ];
                }
                ''
                  nixfmt --check ${./flake.nix}
                  touch $out
                '';
          };

          formatter = pkgs.nixfmt;
        }
      );
    in
    {
      packages = eachSystem (s: perSystem.${s}.packages);
      apps = eachSystem (s: perSystem.${s}.apps);
      devShells = eachSystem (s: perSystem.${s}.devShells);
      checks = eachSystem (s: perSystem.${s}.checks);
      formatter = eachSystem (s: perSystem.${s}.formatter);
    };
}
