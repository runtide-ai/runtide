#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Zero-downtime Helm upgrade/rollback with readiness, rollout, canary probe, and
# evidence capture for a Runtide Kubernetes deployment.
#
# The script runs a continuous HTTP probe against the server during the Helm
# operation, waits for server/worker rollout and readiness, verifies the
# pre-install/pre-upgrade migration hook Job when migrations are enabled, and
# writes a summary/report to the evidence directory. It never prints database
# URLs or secret values.
#
# Usage:
#   scripts/upgrade-runtide.sh upgrade --namespace NS --release RELEASE \
#     --values FILE --server-url URL [options]
#   scripts/upgrade-runtide.sh verify --namespace NS --release RELEASE \
#     --server-url URL [options]
#   scripts/upgrade-runtide.sh rollback --namespace NS --release RELEASE \
#     --server-url URL [--revision N] [options]
#
# Options:
#   --namespace NS              Kubernetes namespace (required)
#   --release RELEASE           Helm release name (required)
#   --chart-dir DIR             Helm chart directory (default: charts/runtide)
#   --values FILE               Helm values file (required for upgrade)
#   --image-tag TAG             Pass --set image.tag=TAG
#   --image-digest DIGEST       Pass --set image.digest=DIGEST (preferred)
#   --image-repository REPO     Pass --set image.repository=REPO
#   --server-url URL            Server base URL for health/canary probing (required)
#   --timeout DURATION          Helm/rollout timeout (default: 10m)
#   --settle-seconds N          Additional probe seconds after rollout (default: 10)
#   --probe-interval-seconds N  Canary probe interval (default: 1)
#   --allowed-probe-failures N  Allowed failed probes during the operation (default: 0)
#   --backup-dir DIR            Create a pre-upgrade logical backup with
#                               scripts/backup-postgres.sh (requires MA_DATABASE_URL)
#   --skip-migrations           Do not enable/verify the Helm migration hook Job
#   --atomic                    Pass --atomic to helm upgrade
#   --auto-rollback             Roll back to the pre-upgrade revision if
#                               verification fails after an upgrade attempt
#   --revision N                Rollback target revision (default: latest
#                               superseded/deployed revision before current)
#   --evidence-dir DIR          Evidence output directory
#                               (default: evidence/<action>-<UTC timestamp>)
#   -h, --help                  Show this help
#
# Exit status is 0 only when the requested action and all verification checks
# pass. Evidence files are written to the evidence directory for both outcomes.

set -euo pipefail

script_dir="$(cd "$(dirname "$0")" && pwd)"
repo_root="$(cd "$script_dir/.." && pwd)"

usage() {
  sed -n '2,47p' "$0"
}

action="upgrade"
namespace=""
release=""
chart_dir="$repo_root/charts/runtide"
values_file=""
image_tag=""
image_digest=""
image_repository=""
server_url=""
timeout="10m"
settle_seconds=10
probe_interval=1
allowed_probe_failures=0
backup_dir=""
skip_migrations=false
atomic=false
auto_rollback=false
revision=""
evidence_dir=""

while [ "$#" -gt 0 ]; do
  case "$1" in
    upgrade|verify|rollback)
      action="$1"
      shift
      ;;
    --namespace)
      [ "$#" -ge 2 ] || { echo "--namespace requires a value" >&2; exit 2; }
      namespace="$2"
      shift 2
      ;;
    --release)
      [ "$#" -ge 2 ] || { echo "--release requires a value" >&2; exit 2; }
      release="$2"
      shift 2
      ;;
    --chart-dir)
      [ "$#" -ge 2 ] || { echo "--chart-dir requires a value" >&2; exit 2; }
      chart_dir="$2"
      shift 2
      ;;
    --values)
      [ "$#" -ge 2 ] || { echo "--values requires a value" >&2; exit 2; }
      values_file="$2"
      shift 2
      ;;
    --image-tag)
      [ "$#" -ge 2 ] || { echo "--image-tag requires a value" >&2; exit 2; }
      image_tag="$2"
      shift 2
      ;;
    --image-digest)
      [ "$#" -ge 2 ] || { echo "--image-digest requires a value" >&2; exit 2; }
      image_digest="$2"
      shift 2
      ;;
    --image-repository)
      [ "$#" -ge 2 ] || { echo "--image-repository requires a value" >&2; exit 2; }
      image_repository="$2"
      shift 2
      ;;
    --server-url)
      [ "$#" -ge 2 ] || { echo "--server-url requires a value" >&2; exit 2; }
      server_url="$2"
      shift 2
      ;;
    --timeout)
      [ "$#" -ge 2 ] || { echo "--timeout requires a value" >&2; exit 2; }
      timeout="$2"
      shift 2
      ;;
    --settle-seconds)
      [ "$#" -ge 2 ] || { echo "--settle-seconds requires a value" >&2; exit 2; }
      settle_seconds="$2"
      shift 2
      ;;
    --probe-interval-seconds)
      [ "$#" -ge 2 ] || { echo "--probe-interval-seconds requires a value" >&2; exit 2; }
      probe_interval="$2"
      shift 2
      ;;
    --allowed-probe-failures)
      [ "$#" -ge 2 ] || { echo "--allowed-probe-failures requires a value" >&2; exit 2; }
      allowed_probe_failures="$2"
      shift 2
      ;;
    --backup-dir)
      [ "$#" -ge 2 ] || { echo "--backup-dir requires a value" >&2; exit 2; }
      backup_dir="$2"
      shift 2
      ;;
    --skip-migrations)
      skip_migrations=true
      shift
      ;;
    --atomic)
      atomic=true
      shift
      ;;
    --auto-rollback)
      auto_rollback=true
      shift
      ;;
    --revision)
      [ "$#" -ge 2 ] || { echo "--revision requires a value" >&2; exit 2; }
      revision="$2"
      shift 2
      ;;
    --evidence-dir)
      [ "$#" -ge 2 ] || { echo "--evidence-dir requires a value" >&2; exit 2; }
      evidence_dir="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    --)
      shift
      [ "$#" -eq 0 ] || { echo "unexpected positional arguments" >&2; exit 2; }
      break
      ;;
    *)
      echo "unknown option: $1" >&2
      exit 2
      ;;
  esac
done

case "$action" in
  upgrade|verify|rollback) ;;
  *)
    echo "action must be upgrade, verify, or rollback" >&2
    exit 2
    ;;
esac
if [ -z "$namespace" ] || [ -z "$release" ]; then
  echo "--namespace and --release are required" >&2
  exit 2
fi
if [ "$action" = "upgrade" ]; then
  if [ -z "$values_file" ] || [ ! -f "$values_file" ]; then
    echo "upgrade requires an existing --values FILE" >&2
    exit 2
  fi
  if [ ! -d "$chart_dir" ]; then
    echo "chart directory not found: $chart_dir" >&2
    exit 2
  fi
fi
if [ -z "$server_url" ]; then
  echo "--server-url is required for health/canary checks" >&2
  exit 2
fi
for numeric in settle_seconds probe_interval allowed_probe_failures; do
  value="${!numeric}"
  if ! [[ "$value" =~ ^[0-9]+$ ]]; then
    echo "$numeric must be a non-negative integer" >&2
    exit 2
  fi
done
if [ "$probe_interval" -lt 1 ]; then
  echo "--probe-interval-seconds must be at least 1" >&2
  exit 2
fi
if [ -n "$revision" ] && ! [[ "$revision" =~ ^[0-9]+$ ]]; then
  echo "--revision must be a positive integer" >&2
  exit 2
fi

loopback_http_re='^http://(localhost|127\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}|\[::1\])(:[0-9]{1,5})?(/.*)?$'
case "$server_url" in
  https://*) ;;
  *)
    if ! [[ "$server_url" =~ $loopback_http_re ]]; then
      echo "--server-url must use https (loopback http is allowed for port-forward tunnels)" >&2
      exit 2
    fi
    ;;
esac
server_url="${server_url%/}"

required_tools=(kubectl curl)
if [ "$action" != "verify" ]; then
  required_tools+=(helm)
fi
if [ "$action" = "upgrade" ] && [ -n "$backup_dir" ]; then
  required_tools+=(python3)
fi
for tool in "${required_tools[@]}"; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "$tool is required" >&2
    exit 1
  fi
done

timestamp="$(date -u +%Y%m%dT%H%M%SZ)"
started_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
if [ -z "$evidence_dir" ]; then
  evidence_dir="evidence/$action-$timestamp"
fi
mkdir -p "$evidence_dir"
: >"$evidence_dir/summary.txt"
: >"$evidence_dir/commands.log"

tmpdir="$(mktemp -d)"
PROBE_PID=""
PROBE_STOP=""
PROBE_OUT=""
RESULT="PASS"
FAIL_COUNT=0
FINALIZED=false
SUMMARY_WRITTEN=false

before_revision=""
after_revision=""
before_server_image="not-found"
after_server_image=""
before_worker_image="not-found"
after_worker_image=""
before_migrations="unavailable"
after_migrations="unavailable"
migrations_job="not-found"
migrations_job_succeeded="false"
backup_file=""
backup_checksum=""
rollout_server="not-run"
rollout_worker="not-run"
probe_ok=0
probe_health_fail=0
probe_ready_fail=0
probe_last_failure=""
endpoint_ready_count=0
verify_healthz="not-run"
verify_readyz="not-run"
rollback_target=""
rollback_result="not-run"
server_deploy=""
worker_deploy=""
helm_upgrade_log="$evidence_dir/helm.log"

report() {
  printf '%s\n' "$*"
}

display_path() {
  local path="$1"
  case "$path" in
    "$repo_root"/*) printf '%s' "${path#"$repo_root"/}" ;;
    *) printf '%s' "$path" ;;
  esac
}

record_cmd() {
  printf '%s\n' "$*" >>"$evidence_dir/commands.log"
}

mark_fail() {
  RESULT="FAIL"
  FAIL_COUNT=$((FAIL_COUNT + 1))
  report "FAIL $*"
}

mark_pass() {
  report "PASS $*"
}

stop_probe() {
  if [ -n "${PROBE_PID:-}" ]; then
    : >"$PROBE_STOP" 2>/dev/null || true
    wait "$PROBE_PID" 2>/dev/null || true
    PROBE_PID=""
  fi
}

on_exit() {
  if [ -n "${PROBE_PID:-}" ]; then
    kill "$PROBE_PID" 2>/dev/null || true
  fi
  if [ "$FINALIZED" != true ] && [ "$SUMMARY_WRITTEN" != true ]; then
    RESULT="FAIL"
    write_summary >/dev/null 2>&1 || true
  fi
  rm -rf "$tmpdir"
}
trap on_exit EXIT

write_summary() {
  SUMMARY_WRITTEN=true
  {
    printf 'action=%s\n' "$action"
    printf 'started_at=%s\n' "$started_at"
    printf 'finished_at=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    printf 'namespace=%s\n' "$namespace"
    printf 'release=%s\n' "$release"
    printf 'chart_dir=%s\n' "$(display_path "$chart_dir")"
    printf 'values_file=%s\n' "$(display_path "${values_file:-}")"
    printf 'image_tag=%s\n' "${image_tag:-}"
    printf 'image_digest=%s\n' "${image_digest:-}"
    printf 'image_repository=%s\n' "${image_repository:-}"
    printf 'server_url=%s\n' "$server_url"
    printf 'before_revision=%s\n' "${before_revision:-not-found}"
    printf 'after_revision=%s\n' "${after_revision:-not-found}"
    printf 'before_server_image=%s\n' "$before_server_image"
    printf 'after_server_image=%s\n' "${after_server_image:-not-run}"
    printf 'before_worker_image=%s\n' "$before_worker_image"
    printf 'after_worker_image=%s\n' "${after_worker_image:-not-run}"
    printf 'before_migrations=%s\n' "$before_migrations"
    printf 'after_migrations=%s\n' "$after_migrations"
    printf 'migrations_job=%s\n' "$migrations_job"
    printf 'migrations_job_succeeded=%s\n' "$migrations_job_succeeded"
    printf 'backup_file=%s\n' "${backup_file:-}"
    printf 'backup_checksum=%s\n' "${backup_checksum:-}"
    printf 'rollout_server=%s\n' "$rollout_server"
    printf 'rollout_worker=%s\n' "$rollout_worker"
    printf 'probe_ok=%s\n' "$probe_ok"
    printf 'probe_health_fail=%s\n' "$probe_health_fail"
    printf 'probe_ready_fail=%s\n' "$probe_ready_fail"
    printf 'probe_last_failure=%s\n' "$probe_last_failure"
    printf 'endpoint_ready_count=%s\n' "$endpoint_ready_count"
    printf 'verify_healthz=%s\n' "$verify_healthz"
    printf 'verify_readyz=%s\n' "$verify_readyz"
    printf 'rollback_target=%s\n' "$rollback_target"
    printf 'rollback_result=%s\n' "$rollback_result"
    printf 'result=%s\n' "$RESULT"
  } >"$evidence_dir/summary.txt"
}

finalize() {
  write_summary
  FINALIZED=true
  report "SUMMARY action=$action release=$release result=$RESULT"
  report "evidence_dir=$evidence_dir"
  if [ "$RESULT" = "PASS" ]; then
    exit 0
  else
    exit 1
  fi
}

http_code() {
  local path="$1"
  curl -sS --max-time 5 -o /dev/null -w '%{http_code}' "$server_url$path" 2>/dev/null || true
}

find_deploy() {
  local component="$1"
  kubectl -n "$namespace" get deploy \
    -l "app.kubernetes.io/instance=$release,app.kubernetes.io/component=$component" \
    -o json 2>/dev/null | python3 -c 'import json,sys
try:
    data=json.load(sys.stdin); items=data.get("items", [])
    print(items[0]["metadata"]["name"] if len(items) == 1 else "")
except Exception:
    print("")' 2>/dev/null || true
}

deployment_image() {
  local deployment="$1"
  kubectl -n "$namespace" get deploy "$deployment" -o json 2>/dev/null | python3 -c 'import json,sys
try:
    dep=json.load(sys.stdin)
    containers=dep["spec"]["template"]["spec"].get("containers", [])
    print(containers[0].get("image", "") if containers else "")
except Exception:
    print("")' 2>/dev/null || true
}

deployment_ready_replicas() {
  local deployment="$1"
  kubectl -n "$namespace" get deploy "$deployment" -o json 2>/dev/null | python3 -c 'import json,sys
try:
    dep=json.load(sys.stdin)
    print(dep.get("status", {}).get("readyReplicas", 0) or 0)
except Exception:
    print(0)' 2>/dev/null || true
}

helm_history_json() {
  if ! command -v helm >/dev/null 2>&1; then
    return 0
  fi
  helm history "$release" --namespace "$namespace" --max 50 -o json 2>/dev/null || true
}

current_revision() {
  helm_history_json | python3 -c 'import json,sys
try:
    data=json.load(sys.stdin)
except Exception:
    data=[]
if not isinstance(data, list) or not data:
    print("")
else:
    chosen=max(data, key=lambda e: int(e.get("revision", 0)))
    print(chosen.get("revision", ""))' 2>/dev/null || true
}

previous_revision() {
  local current="$1"
  helm_history_json >"$tmpdir/history.json"
  python3 - "$current" "$tmpdir/history.json" <<'PY'
import json, sys
current = int(sys.argv[1]) if sys.argv[1] else 0
try:
    with open(sys.argv[2], encoding="utf-8") as handle:
        data = json.load(handle)
except Exception:
    data = []
if not isinstance(data, list):
    data = []
candidates = []
for entry in data:
    try:
        rev = int(entry.get("revision", 0))
    except Exception:
        continue
    if rev < current and entry.get("status") in ("deployed", "superseded"):
        candidates.append(rev)
print(max(candidates) if candidates else "")
PY
}

db_migration_state() {
  if ! command -v psql >/dev/null 2>&1; then
    echo "unavailable"
    return
  fi
  local url="${MA_DATABASE_MIGRATE_URL:-${MA_DATABASE_URL:-}}"
  if [ -z "$url" ]; then
    echo "unavailable"
    return
  fi
  local exports
  exports="$(printf '%s' "$url" | python3 -c '
import shlex, sys, urllib.parse
u = urllib.parse.urlsplit(sys.stdin.read())
values = {
    "PGHOST": u.hostname or "",
    "PGPORT": str(u.port or 5432),
    "PGUSER": urllib.parse.unquote(u.username or ""),
    "PGPASSWORD": urllib.parse.unquote(u.password or ""),
    "PGDATABASE": urllib.parse.unquote(u.path.lstrip("/").split("/")[0]),
}
for key, value in urllib.parse.parse_qsl(u.query):
    if key.lower() == "sslmode":
        values["PGSSLMODE"] = value
for name, value in values.items():
    if value:
        print(f"export {name}={shlex.quote(value)}")
')" || { echo "unavailable"; return; }
  (
    eval "$exports"
    psql --no-psqlrc -v ON_ERROR_STOP=1 -qAt \
      -c "SELECT count(*), COALESCE(MAX(version), 0) FROM _sqlx_migrations WHERE success;"
  ) 2>/dev/null | head -1 || echo "unavailable"
}

probe_loop() {
  local ok=0 health_fail=0 ready_fail=0 last=""
  while [ ! -f "$PROBE_STOP" ]; do
    local code
    code="$(http_code /healthz)"
    if [ "$code" = "200" ]; then
      ok=$((ok + 1))
    else
      health_fail=$((health_fail + 1))
      last="healthz:HTTP${code:-000}"
    fi
    code="$(http_code /readyz)"
    if [ "$code" = "200" ]; then
      ok=$((ok + 1))
    else
      ready_fail=$((ready_fail + 1))
      last="readyz:HTTP${code:-000}"
    fi
    sleep "$probe_interval"
  done
  {
    printf 'ok=%s\n' "$ok"
    printf 'health_fail=%s\n' "$health_fail"
    printf 'ready_fail=%s\n' "$ready_fail"
    printf 'last_failure=%s\n' "$last"
  } >"$PROBE_OUT"
}

start_probe() {
  PROBE_STOP="$tmpdir/probe.stop"
  PROBE_OUT="$tmpdir/probe.result"
  rm -f "$PROBE_STOP" "$PROBE_OUT"
  (
    probe_loop
  ) &
  PROBE_PID=$!
}

parse_probe_result() {
  if [ ! -f "$PROBE_OUT" ]; then
    probe_ok=0
    probe_health_fail=0
    probe_ready_fail=0
    probe_last_failure="probe-output-missing"
    return
  fi
  probe_ok="$(sed -n 's/^ok=//p' "$PROBE_OUT" | head -1)"
  probe_health_fail="$(sed -n 's/^health_fail=//p' "$PROBE_OUT" | head -1)"
  probe_ready_fail="$(sed -n 's/^ready_fail=//p' "$PROBE_OUT" | head -1)"
  probe_last_failure="$(sed -n 's/^last_failure=//p' "$PROBE_OUT" | head -1)"
  cp "$PROBE_OUT" "$evidence_dir/probe.txt" 2>/dev/null || true
}

check_probe_budget() {
  local failures=$((probe_health_fail + probe_ready_fail))
  if [ "$failures" -le "$allowed_probe_failures" ]; then
    mark_pass "canary probe health_fail=$probe_health_fail ready_fail=$probe_ready_fail allowed=$allowed_probe_failures"
  else
    mark_fail "canary probe observed $failures failure(s) (allowed $allowed_probe_failures); last=$probe_last_failure"
  fi
}

wait_rollout() {
  local deployment="$1"
  if [ -z "$deployment" ]; then
    echo "deployment not found"
    return 1
  fi
  kubectl -n "$namespace" rollout status "deployment/$deployment" --timeout="$timeout" 2>&1
}

endpoint_count() {
  local svc_name
  svc_name="$(kubectl -n "$namespace" get svc \
    -l "app.kubernetes.io/instance=$release,app.kubernetes.io/component=server" \
    -o json 2>/dev/null | python3 -c 'import json,sys
try:
    items=json.load(sys.stdin).get("items", [])
    print(items[0]["metadata"]["name"] if items else "")
except Exception:
    print("")' 2>/dev/null || true)"
  [ -n "$svc_name" ] || { echo 0; return; }
  kubectl -n "$namespace" get endpoints "$svc_name" -o json 2>/dev/null | python3 -c 'import json,sys
try:
    data=json.load(sys.stdin)
    total=sum(len(s.get("addresses", []) or []) for s in data.get("subsets", []) or [])
    print(total)
except Exception:
    print(0)' 2>/dev/null || echo 0
}

verify_deployment_state() {
  local server_name worker_name ready endpoints
  server_name="$(find_deploy server)"
  worker_name="$(find_deploy worker)"
  if [ -z "$server_name" ] || [ -z "$worker_name" ]; then
    mark_fail "expected one server Deployment and one worker Deployment for release $release"
    return 1
  fi
  server_deploy="$server_name"
  worker_deploy="$worker_name"
  after_server_image="$(deployment_image "$server_name")"
  after_worker_image="$(deployment_image "$worker_name")"
  ready="$(deployment_ready_replicas "$server_name")"
  if [[ "$ready" =~ ^[0-9]+$ ]] && [ "$ready" -ge 2 ]; then
    mark_pass "server readyReplicas=$ready"
  else
    mark_fail "server readyReplicas must be >= 2 (got ${ready:-0})"
  fi
  ready="$(deployment_ready_replicas "$worker_name")"
  if [[ "$ready" =~ ^[0-9]+$ ]] && [ "$ready" -ge 2 ]; then
    mark_pass "worker readyReplicas=$ready"
  else
    mark_fail "worker readyReplicas must be >= 2 (got ${ready:-0})"
  fi
  endpoints="$(endpoint_count)"
  endpoint_ready_count="${endpoints:-0}"
  if [[ "$endpoint_ready_count" =~ ^[0-9]+$ ]] && [ "$endpoint_ready_count" -ge 2 ]; then
    mark_pass "server Service has $endpoint_ready_count ready endpoint(s)"
  else
    mark_fail "server Service must have >= 2 ready endpoints (got ${endpoint_ready_count:-0})"
  fi
  verify_healthz="$(http_code /healthz)"
  if [ "$verify_healthz" = "200" ]; then
    mark_pass "GET /healthz returned 200"
  else
    mark_fail "GET /healthz failed (HTTP ${verify_healthz:-000})"
  fi
  verify_readyz="$(http_code /readyz)"
  if [ "$verify_readyz" = "200" ]; then
    mark_pass "GET /readyz returned 200"
  else
    mark_fail "GET /readyz failed (HTTP ${verify_readyz:-000})"
  fi
}

check_migration_job() {
  local jobs_json="$tmpdir/migrate-jobs.json"
  if ! kubectl -n "$namespace" get jobs \
    -l "app.kubernetes.io/instance=$release,app.kubernetes.io/component=migrate" \
    -o json >"$jobs_json" 2>/dev/null; then
    mark_fail "could not list migration hook Job"
    return
  fi
  local info
  info="$(python3 - "$jobs_json" <<'PY'
import json, sys
try:
    with open(sys.argv[1], encoding="utf-8") as handle:
        data = json.load(handle)
except Exception:
    data = {"items": []}
items = data.get("items", []) or []
if not items:
    print("not-found\tfalse")
else:
    items.sort(key=lambda item: (item.get("metadata", {}).get("creationTimestamp", ""), item.get("metadata", {}).get("name", "")))
    job = items[-1]
    name = job.get("metadata", {}).get("name", "")
    succeeded = int(job.get("status", {}).get("succeeded", 0) or 0)
    failed = int(job.get("status", {}).get("failed", 0) or 0)
    print(f"{name}\t{'true' if succeeded >= 1 and failed == 0 else 'false'}")
PY
)"
  migrations_job="${info%%$'\t'*}"
  migrations_job_succeeded="${info#*$'\t'}"
  if [ "$migrations_job" = "not-found" ]; then
    mark_fail "migration hook Job not found; set values migrations.enabled=true or verify the hook ran"
    return
  fi
  if [ "$migrations_job_succeeded" = "true" ]; then
    mark_pass "migration Job $migrations_job succeeded"
  else
    mark_fail "migration Job $migrations_job did not succeed"
  fi
  local pod
  pod="$(kubectl -n "$namespace" get pods -l "job-name=$migrations_job" -o json 2>/dev/null | python3 -c 'import json,sys
try:
    items=json.load(sys.stdin).get("items", [])
    print(items[0]["metadata"]["name"] if items else "")
except Exception:
    print("")' 2>/dev/null || true)"
  if [ -n "$pod" ]; then
    kubectl -n "$namespace" logs "$pod" --tail=200 >"$evidence_dir/migrations.log" 2>&1 || true
  fi
}

run_backup() {
  if [ -z "$backup_dir" ]; then
    report "SKIP backup not requested (pass --backup-dir to create a pre-upgrade logical dump)"
    return
  fi
  if [ -z "${MA_DATABASE_URL:-}" ]; then
    mark_fail "backup requested but MA_DATABASE_URL is not set"
    finalize
  fi
  if ! command -v python3 >/dev/null 2>&1; then
    mark_fail "backup requested but python3 is unavailable"
    finalize
  fi
  mkdir -p "$backup_dir"
  backup_file="$backup_dir/runtide-$timestamp.dump"
  record_cmd "bash scripts/backup-postgres.sh --output $backup_file"
  if bash "$repo_root/scripts/backup-postgres.sh" --output "$backup_file" >"$evidence_dir/backup.log" 2>&1; then
    backup_checksum="$(sed -n 's/^sha256=//p' "$evidence_dir/backup.log" | head -1)"
    mark_pass "pre-upgrade backup created: $(basename "$backup_file")"
  else
    mark_fail "pre-upgrade backup failed; aborting upgrade"
    finalize
  fi
}

preflight() {
  if ! kubectl -n "$namespace" get deploy -l "app.kubernetes.io/instance=$release" -o name >/dev/null 2>"$tmpdir/kubectl.err"; then
    mark_fail "cannot access namespace $namespace or list deployments"
    finalize
  fi
  if [ "$action" = "upgrade" ]; then
    local code
    code="$(http_code /readyz)"
    if [ "$code" != "200" ]; then
      mark_fail "baseline /readyz failed before upgrade (HTTP ${code:-000}); refusing to start a zero-downtime upgrade from an unready release"
      finalize
    fi
    mark_pass "baseline /readyz returned 200"
  elif [ "$action" = "rollback" ]; then
    local code
    code="$(http_code /readyz)"
    report "INFO baseline /readyz before rollback returned HTTP ${code:-000}"
  fi

  local history
  history="$(helm_history_json)"
  if [ -n "$history" ]; then
    before_revision="$(printf '%s' "$history" | python3 -c 'import json,sys
try:
    data=json.load(sys.stdin)
except Exception:
    data=[]
if isinstance(data, list) and data:
    deployed=[e for e in data if e.get("status") == "deployed"]
    chosen=max(deployed or data, key=lambda e: int(e.get("revision", 0)))
    print(chosen.get("revision", ""))' 2>/dev/null || true)"
  else
    before_revision=""
  fi

  server_deploy="$(find_deploy server)"
  worker_deploy="$(find_deploy worker)"
  if [ -n "$server_deploy" ]; then
    before_server_image="$(deployment_image "$server_deploy")"
  fi
  if [ -n "$worker_deploy" ]; then
    before_worker_image="$(deployment_image "$worker_deploy")"
  fi
  before_migrations="$(db_migration_state)"
  report "INFO preflight release=$release before_revision=${before_revision:-not-found} server_image=$before_server_image worker_image=$before_worker_image migrations=$before_migrations"
}

verify_action() {
  start_probe
  sleep "$settle_seconds"
  stop_probe
  parse_probe_result
  verify_deployment_state || true
  check_probe_budget
}

upgrade_action() {
  run_backup
  if [ -z "$before_revision" ]; then
    report "INFO release not found; this is a fresh install"
  fi

  start_probe
  local -a helm_args=(upgrade --install "$release" "$chart_dir" --namespace "$namespace" --values "$values_file" --wait --timeout "$timeout")
  [ -n "$image_tag" ] && helm_args+=(--set "image.tag=$image_tag")
  [ -n "$image_digest" ] && helm_args+=(--set "image.digest=$image_digest")
  [ -n "$image_repository" ] && helm_args+=(--set "image.repository=$image_repository")
  if [ "$skip_migrations" != true ]; then
    helm_args+=(--set migrations.enabled=true)
  fi
  if [ "$atomic" = true ]; then
    helm_args+=(--atomic)
  fi
  record_cmd "helm ${helm_args[*]}"
  if helm "${helm_args[@]}" >"$helm_upgrade_log" 2>&1; then
    mark_pass "helm upgrade completed"
  else
    mark_fail "helm upgrade failed; see $helm_upgrade_log"
  fi

  after_revision="$(current_revision)"
  if [ -z "$after_revision" ]; then
    after_revision="unknown"
  fi

  server_deploy="$(find_deploy server)"
  worker_deploy="$(find_deploy worker)"
  if [ -n "$server_deploy" ]; then
    if wait_rollout "$server_deploy" >"$evidence_dir/rollout-server.log" 2>&1; then
      rollout_server="passed"
      mark_pass "server rollout completed"
    else
      rollout_server="failed"
      mark_fail "server rollout failed; see $evidence_dir/rollout-server.log"
    fi
  else
    rollout_server="failed"
    mark_fail "server Deployment not found after upgrade"
  fi
  if [ -n "$worker_deploy" ]; then
    if wait_rollout "$worker_deploy" >"$evidence_dir/rollout-worker.log" 2>&1; then
      rollout_worker="passed"
      mark_pass "worker rollout completed"
    else
      rollout_worker="failed"
      mark_fail "worker rollout failed; see $evidence_dir/rollout-worker.log"
    fi
  else
    rollout_worker="failed"
    mark_fail "worker Deployment not found after upgrade"
  fi

  if [ "$skip_migrations" = true ]; then
    migrations_job="skipped"
    migrations_job_succeeded="skipped"
    report "SKIP migration hook verification skipped by --skip-migrations"
  else
    check_migration_job
  fi

  if [ "$settle_seconds" -gt 0 ]; then
    sleep "$settle_seconds"
  fi
  stop_probe
  parse_probe_result
  verify_deployment_state || true
  check_probe_budget
  after_migrations="$(db_migration_state)"

  if [ "$RESULT" = "FAIL" ] && [ "$auto_rollback" = true ] && [ -n "$before_revision" ]; then
    report "INFO verification failed; attempting automatic rollback to revision $before_revision"
    rollback_to "$before_revision"
  fi
  finalize
}

rollback_to() {
  local target="$1"
  local failures_before="$FAIL_COUNT"
  rollback_target="$target"
  start_probe
  record_cmd "helm rollback $release $target --namespace $namespace --wait --timeout $timeout"
  if helm rollback "$release" "$target" --namespace "$namespace" --wait --timeout "$timeout" >"$evidence_dir/helm-rollback.log" 2>&1; then
    mark_pass "helm rollback to revision $target completed"
  else
    mark_fail "helm rollback to revision $target failed; see $evidence_dir/helm-rollback.log"
  fi
  server_deploy="$(find_deploy server)"
  worker_deploy="$(find_deploy worker)"
  if [ -n "$server_deploy" ]; then
    if wait_rollout "$server_deploy" >"$evidence_dir/rollback-rollout-server.log" 2>&1; then
      mark_pass "server rollout after rollback completed"
    else
      mark_fail "server rollout after rollback failed"
    fi
  fi
  if [ -n "$worker_deploy" ]; then
    if wait_rollout "$worker_deploy" >"$evidence_dir/rollback-rollout-worker.log" 2>&1; then
      mark_pass "worker rollout after rollback completed"
    else
      mark_fail "worker rollout after rollback failed"
    fi
  fi
  if [ "$settle_seconds" -gt 0 ]; then
    sleep "$settle_seconds"
  fi
  stop_probe
  parse_probe_result
  verify_deployment_state || true
  check_probe_budget
  if [ "$FAIL_COUNT" -eq "$failures_before" ]; then
    rollback_result="passed"
  else
    rollback_result="failed"
  fi
  after_revision="$(current_revision)"
  if [ -n "$server_deploy" ]; then
    after_server_image="$(deployment_image "$server_deploy")"
  fi
  if [ -n "$worker_deploy" ]; then
    after_worker_image="$(deployment_image "$worker_deploy")"
  fi
  after_migrations="$(db_migration_state)"
}

rollback_action() {
  local target="$1"
  rollback_to "$target"
  finalize
}

if ! command -v python3 >/dev/null 2>&1; then
  echo "python3 is required" >&2
  exit 1
fi

preflight
case "$action" in
  verify)
    verify_action
    finalize
    ;;
  upgrade)
    upgrade_action
    ;;
  rollback)
    if [ -z "$revision" ]; then
      local_current="$(current_revision)"
      if [ -z "$local_current" ]; then
        mark_fail "cannot determine current Helm revision for rollback"
        finalize
      fi
      revision="$(previous_revision "$local_current")"
      if [ -z "$revision" ]; then
        mark_fail "no previous deployed/superseded revision found to roll back to"
        finalize
      fi
    fi
    rollback_action "$revision"
    ;;
esac
