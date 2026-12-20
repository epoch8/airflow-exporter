## Development environment

Dev and test environments are built with [Nix](https://nixos.org/download/)
(flakes enabled). Nix provides the tooling (uv, Postgres, jq). uv installs
Python and Airflow using Airflow's official constraint files. The supported
versions are listed in [`ci/matrix.json`](ci/matrix.json), which CI reads too.
On NixOS, enable `programs.nix-ld.enable = true` so uv's managed Python
binaries can execute.

Enter a shell for a specific Airflow version:

```shell
nix develop .#af-3_4_0     # any version from ci/matrix.json, dots → underscores
nix develop                # newest version in the matrix
```

The first entry builds `.envs/af-<version>/` (venv + `AIRFLOW_HOME`). Later
entries reuse it. Inside the shell:

- `airflow`, `python`, `pytest`, `ty` and `ruff` come from that version's venv.
- The exporter is installed in editable mode, so code changes are picked up
  on the next Airflow restart, e.g. `airflow api-server` and then
  http://localhost:8080/admin/metrics/.
- `AIRFLOW_HOME` is per version, and `dags/` is a symlink to `tests/dags`.

For a version that isn't in the matrix:

```shell
nix run .#shell -- 3.1.0 3.12   # <airflow> [python]
```

### direnv and VS Code

The repo ships an `.envrc`. With [direnv](https://direnv.net/) installed,
run `direnv allow` once and the dev shell activates whenever you `cd` in.
nix-direnv is loaded automatically and caches the shell, so later
activations are instant.

To pick the Airflow version, create a git-ignored `.envrc.local`:

```shell
export AF_SHELL=af-3_1_8
```

`.envrc` keeps `.envs/current` pointing at the active version.

In VS Code, install the recommended extensions (`mkhl.direnv`, Python, ty, Ruff).
The direnv extension loads the environment into VS Code and its terminals.
The workspace settings point the Python interpreter at
`.envs/current/venv/bin/python`. After changing `.envrc.local`, run
**direnv: Reset and reload environment** from the command palette.

## Testing

The end-to-end test starts Airflow in a fresh temporary `AIRFLOW_HOME`,
triggers the test DAGs and checks `/admin/metrics/`. CI runs exactly the same
command:

```shell
nix run .#e2e -- 3.4.0                  # one version (SQLite)
nix run .#e2e -- 3.4.0 --db postgres    # against a throwaway local Postgres
nix run .#e2e-all                       # the whole matrix
```

To add or drop an Airflow version, edit `ci/matrix.json`.

Without Nix, `ci/af.sh` works the same way if `uv` and `jq` are installed
(plus `postgresql` for `--db postgres`).
