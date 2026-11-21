#!/usr/bin/env bash
# Per-Airflow-version environments for airflow-exporter.
#
#   af.sh setup <airflow> [python]            create/refresh .envs/af-<airflow>
#   af.sh env   <airflow> [python]            setup, then print `export` lines (used by nix devShells)
#   af.sh shell <airflow> [python]            setup, then start $SHELL inside the environment
#   af.sh e2e   <airflow> [python] [--db sqlite|postgres]
#                                             end-to-end test in a fresh, throwaway AIRFLOW_HOME
#   af.sh e2e-all [--db sqlite|postgres]      e2e for every row of ci/matrix.json
#
# Python defaults to the version listed for <airflow> in ci/matrix.json (3.12 if not listed).
# Must be run from inside the repository. Expects uv and jq on PATH (the nix flake provides them).
set -euo pipefail

log() { echo ">>> $*" >&2; }
die() { echo "error: $*" >&2; exit 1; }

find_root() {
  local d=$PWD
  while [[ $d != / ]]; do
    if [[ -f $d/ci/matrix.json && -f $d/pyproject.toml ]]; then echo "$d"; return; fi
    d=$(dirname "$d")
  done
  die "run this from inside the airflow-exporter repository"
}

ROOT=$(find_root)
MATRIX=$ROOT/ci/matrix.json

default_python() {
  local py
  py=$(jq -r --arg af "$1" '.[] | select(.airflow == $af) | .python' "$MATRIX" | head -n1)
  echo "${py:-3.12}"
}

constraints_url() {
  echo "https://raw.githubusercontent.com/apache/airflow/constraints-$1/constraints-$2.txt"
}

EXTRA_DEPS=(wtforms)

# Hash install-relevant sections of pyproject.toml (skipping comments, blank
# lines, and non-hatch [tool.*] sections like [tool.ruff]) plus EXTRA_DEPS.
deps_hash() {
  local section="" line trimmed
  {
    printf '%s\n' "${EXTRA_DEPS[@]}"
    while IFS= read -r line || [[ -n $line ]]; do
      trimmed=${line#"${line%%[![:space:]]*}"}
      trimmed=${trimmed%"${trimmed##*[![:space:]]}"}
      [[ -z $trimmed || $trimmed == \#* ]] && continue
      if [[ $trimmed == \[*\] ]]; then
        section=$trimmed
      fi
      case $section in
        ""|\[project*|\[dependency-groups\]|\[build-system\]|\[tool.hatch*)
          printf '%s\n' "$trimmed"
          ;;
      esac
    done < "$ROOT/pyproject.toml"
  } | sha256sum | cut -d' ' -f1
}

# Internal helper: assumes caller holds $env_dir/.lock.
setup_venv_unlocked() {
  local af=$1 py=$2
  local env_dir=$ROOT/.envs/af-$af
  local venv=$env_dir/venv
  local stamp_want
  stamp_want="$af $py $(deps_hash)"

  if [[ -f $env_dir/.stamp && $(cat "$env_dir/.stamp") == "$stamp_want" && -x $venv/bin/airflow ]]; then
    return
  fi

  log "creating $venv (Airflow $af, Python $py)"
  rm -rf "$venv" "$env_dir/.stamp"
  uv venv --quiet --managed-python --python "$py" "$venv" >&2
  (cd "$ROOT" && uv pip install --quiet --python "$venv/bin/python" \
    "apache-airflow==$af" "${EXTRA_DEPS[@]}" \
    -e . --group dev \
    --constraint "$(constraints_url "$af" "$py")") >&2
  echo "$stamp_want" > "$env_dir/.stamp"
}

# Create (or reuse) the venv for one Airflow version. Reinstalls when the
# Airflow/Python pair or pyproject.toml changes; the exporter is installed
# editable, so source edits need no reinstall.
# Runs in a subshell holding a lock, so concurrent shells/e2e runs don't
# build the same venv at once.
setup_venv() (
  local af=$1 py=$2
  local env_dir=$ROOT/.envs/af-$af
  mkdir -p "$env_dir"
  exec {lock}>"$env_dir/.lock"
  flock "$lock"
  setup_venv_unlocked "$af" "$py"
)

ensure_postgres_drivers() (
  local af=$1 py=$2
  local env_dir=$ROOT/.envs/af-$af
  local venv=$env_dir/venv
  if "$venv/bin/python" -c "import psycopg2, asyncpg" 2>/dev/null; then
    return
  fi
  mkdir -p "$env_dir"
  exec {lock}>"$env_dir/.lock"
  flock "$lock"
  if "$venv/bin/python" -c "import psycopg2, asyncpg" 2>/dev/null; then
    return
  fi
  log "installing postgres drivers into $venv"
  uv pip install --quiet --python "$venv/bin/python" psycopg2-binary asyncpg \
    --constraint "$(constraints_url "$af" "$py")" >&2
)

# Make an AIRFLOW_HOME: tests/dags is symlinked (edits are picked up live),
# airflow.cfg is seeded with the database pointed at <db_url> if not yet present.
seed_home() {
  local home=$1 db_url=$2
  mkdir -p "$home"
  ln -sfn "$ROOT/tests/dags" "$home/dags"
  if [[ ! -f $home/airflow.cfg ]]; then
    local db_url_escaped=${db_url//\\/\\\\}
    db_url_escaped=${db_url_escaped//&/\\&}
    db_url_escaped=${db_url_escaped//|/\\|}
    sed "s|^sql_alchemy_conn *=.*|sql_alchemy_conn = $db_url_escaped|" "$ROOT/tests/airflow.cfg" > "$home/airflow.cfg"
  fi
}

env_exports() {
  local af=$1
  local env_dir=$ROOT/.envs/af-$af
  printf 'export VIRTUAL_ENV=%q\n' "$env_dir/venv"
  printf "export PATH=%q:\"\$PATH\"\n" "$env_dir/venv/bin"
  printf 'export AIRFLOW_HOME=%q\n' "$env_dir/home"
  printf 'export AF_VERSION=%q\n' "$af"
  printf 'unset PYTHONHOME\n'
}

prepare_dev() (
  local af=$1 py=$2
  local env_dir=$ROOT/.envs/af-$af
  local home=$env_dir/home
  mkdir -p "$env_dir"
  exec {lock}>"$env_dir/.lock"
  flock "$lock"
  setup_venv_unlocked "$af" "$py"
  seed_home "$home" "sqlite:///$home/airflow.db"
  if [[ ! -f $home/airflow.db ]]; then
    log "initialising Airflow DB in $home"
    AIRFLOW_HOME=$home "$env_dir/venv/bin/airflow" db migrate >/dev/null
  fi
)

pick_free_port() {
  "$1" -c 'import socket
with socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    print(s.getsockname()[1])'
}

start_postgres() {
  local dir=$1
  log "starting postgres in $dir"
  initdb --pgdata="$dir/data" --username=airflow --auth=trust >/dev/null
  pg_ctl --pgdata="$dir/data" --log="$dir/postgres.log" --wait \
    --options="-k $dir -c listen_addresses=''" start >/dev/null
  createdb --host="$dir" --username=airflow airflow
}

e2e() {
  local af=$1 py=$2 db=$3
  local venv=$ROOT/.envs/af-$af/venv
  setup_venv "$af" "$py"

  # globals (not `local`): the EXIT trap runs after this function returns
  E2E_TMP=$(mktemp -d "${TMPDIR:-/tmp}/af-e2e-$af.XXXXXX")
  E2E_DB=$db
  E2E_API_PID=""
  local tmp=$E2E_TMP
  # shellcheck disable=SC2329  # invoked via trap
  cleanup() {
    if [[ -n $E2E_API_PID ]]; then
      kill -TERM -- "-$E2E_API_PID" 2>/dev/null || true
      pkill -TERM -P "$E2E_API_PID" 2>/dev/null || true
      kill -TERM "$E2E_API_PID" 2>/dev/null || true
      wait "$E2E_API_PID" 2>/dev/null || true
    fi
    if [[ $E2E_DB == postgres ]]; then pg_ctl --pgdata="$E2E_TMP/pg/data" --mode=immediate stop >/dev/null 2>&1 || true; fi
    rm -rf "$E2E_TMP"
  }
  trap cleanup EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM

  local db_url
  case $db in
    sqlite) db_url="sqlite:///$tmp/home/airflow.db" ;;
    postgres)
      mkdir -p "$tmp/pg"
      start_postgres "$tmp/pg"
      ensure_postgres_drivers "$af" "$py"
      db_url="postgresql+psycopg2://airflow@/airflow?host=$tmp/pg"
      ;;
    *) die "unknown --db '$db' (sqlite|postgres)" ;;
  esac
  seed_home "$tmp/home" "$db_url"

  export AIRFLOW_HOME=$tmp/home
  export PATH=$venv/bin:$PATH
  local port=${AF_PORT:-$(pick_free_port "$venv/bin/python")}
  export AIRFLOW_BASE_URL=http://localhost:$port

  log "[$af/$py/$db] db migrate"
  airflow db migrate
  log "[$af/$py/$db] parse DAGs and trigger"
  airflow dag-processor -n 1
  airflow dags unpause dummy_dag
  airflow dags unpause slow_dag
  airflow dags trigger dummy_dag
  airflow dag-processor -n 1

  log "[$af/$py/$db] api-server on :$port + metrics check"
  "$venv/bin/python" -c 'import os, sys; os.setsid(); os.execvp(sys.argv[1], sys.argv[1:])' \
    airflow api-server --port "$port" < /dev/null > "$tmp/api-server.log" 2>&1 &
  E2E_API_PID=$!
  if ! python "$ROOT/tests/test_metrics_up.py"; then
    echo "---- api-server log ----" >&2
    cat "$tmp/api-server.log" >&2
    return 1
  fi
  log "[$af/$py/$db] OK"
}

cmd=${1:-}; shift || true
case $cmd in
  setup|env|shell)
    [[ $# -ge 1 ]] || die "usage: af.sh $cmd <airflow> [python]"
    af=$1; py=${2:-$(default_python "$af")}
    prepare_dev "$af" "$py"
    case $cmd in
      env) env_exports "$af" ;;
      shell)
        eval "$(env_exports "$af")"
        log "Airflow $af / Python $py — AIRFLOW_HOME=$AIRFLOW_HOME (exit to leave)"
        exec "${SHELL:-bash}"
        ;;
    esac
    ;;
  e2e)
    [[ $# -ge 1 ]] || die "usage: af.sh e2e <airflow> [python] [--db sqlite|postgres]"
    af=$1; shift
    py=""; db=sqlite
    while [[ $# -gt 0 ]]; do
      case $1 in
        --db) db=$2; shift 2 ;;
        *) py=$1; shift ;;
      esac
    done
    e2e "$af" "${py:-$(default_python "$af")}" "$db"
    ;;
  e2e-all)
    db=sqlite
    [[ ${1:-} == --db ]] && db=$2
    failed=()
    while read -r af py; do
      # each run in a subshell so traps/env don't leak between versions
      if ! (e2e "$af" "$py" "$db"); then failed+=("$af/$py"); fi
    done < <(jq -r '.[] | "\(.airflow) \(.python)"' "$MATRIX")
    if [[ ${#failed[@]} -gt 0 ]]; then die "failed: ${failed[*]}"; fi
    log "all versions passed"
    ;;
  *)
    sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'
    [[ -z $cmd ]] && exit 0 || exit 1
    ;;
esac
