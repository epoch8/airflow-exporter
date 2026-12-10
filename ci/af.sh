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

# Create (or reuse) the venv for one Airflow version. Reinstalls when the
# Airflow/Python pair or pyproject.toml changes; the exporter is installed
# editable, so source edits need no reinstall.
# Runs in a subshell holding a lock, so concurrent shells/e2e runs don't
# build the same venv at once.
setup_venv() (
  local af=$1 py=$2
  local env_dir=$ROOT/.envs/af-$af
  local venv=$env_dir/venv
  local stamp_want
  stamp_want="$af $py $(sha256sum "$ROOT/pyproject.toml" | cut -d' ' -f1)"

  mkdir -p "$env_dir"
  exec {lock}>"$env_dir/.lock"
  flock "$lock"

  if [[ -f $env_dir/.stamp && $(cat "$env_dir/.stamp") == "$stamp_want" && -x $venv/bin/airflow ]]; then
    return
  fi

  log "creating $venv (Airflow $af, Python $py)"
  rm -rf "$venv" "$env_dir/.stamp"
  uv venv --quiet --managed-python --python "$py" "$venv" >&2
  (cd "$ROOT" && uv pip install --quiet --python "$venv/bin/python" \
    "apache-airflow==$af" wtforms \
    -e . --group dev \
    --constraint "$(constraints_url "$af" "$py")") >&2
  echo "$stamp_want" > "$env_dir/.stamp"
)

# Make an AIRFLOW_HOME: tests/dags is symlinked (edits are picked up live),
# airflow.cfg is copied with the database pointed at <db_url>.
seed_home() {
  local home=$1 db_url=$2
  mkdir -p "$home"
  ln -sfn "$ROOT/tests/dags" "$home/dags"
  sed "s|^sql_alchemy_conn *=.*|sql_alchemy_conn = $db_url|" "$ROOT/tests/airflow.cfg" > "$home/airflow.cfg"
}

env_exports() {
  local af=$1
  local env_dir=$ROOT/.envs/af-$af
  cat <<EOF
export VIRTUAL_ENV='$env_dir/venv'
export PATH='$env_dir/venv/bin':"\$PATH"
export AIRFLOW_HOME='$env_dir/home'
export AF_VERSION='$af'
unset PYTHONHOME
EOF
}

prepare_dev() {
  local af=$1 py=$2
  setup_venv "$af" "$py"
  local home=$ROOT/.envs/af-$af/home
  seed_home "$home" "sqlite:///$home/airflow.db"
  if [[ ! -f $home/airflow.db ]]; then
    log "initialising Airflow DB in $home"
    AIRFLOW_HOME=$home "$ROOT/.envs/af-$af/venv/bin/airflow" db migrate >/dev/null
  fi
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
      pkill -TERM -P "$E2E_API_PID" 2>/dev/null || true
      kill "$E2E_API_PID" 2>/dev/null || true
      wait "$E2E_API_PID" 2>/dev/null || true
    fi
    if [[ $E2E_DB == postgres ]]; then pg_ctl --pgdata="$E2E_TMP/pg/data" --mode=immediate stop >/dev/null 2>&1 || true; fi
    rm -rf "$E2E_TMP"
  }
  trap cleanup EXIT

  local db_url
  case $db in
    sqlite) db_url="sqlite:///$tmp/home/airflow.db" ;;
    postgres)
      mkdir -p "$tmp/pg"
      start_postgres "$tmp/pg"
      uv pip install --quiet --python "$venv/bin/python" psycopg2-binary asyncpg \
        --constraint "$(constraints_url "$af" "$py")" >&2
      db_url="postgresql+psycopg2://airflow@/airflow?host=$tmp/pg"
      ;;
    *) die "unknown --db '$db' (sqlite|postgres)" ;;
  esac
  seed_home "$tmp/home" "$db_url"

  export AIRFLOW_HOME=$tmp/home
  export PATH=$venv/bin:$PATH
  local port=${AF_PORT:-8080}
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
  airflow api-server --port "$port" > "$tmp/api-server.log" 2>&1 &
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
