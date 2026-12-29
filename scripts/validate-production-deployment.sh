#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Validate a Runtide production deployment configuration and target topology.
#
# The script checks the production profile settings (Vault Transit KMS, S3 blobs,
# container sandbox, https worker URL, required database URLs), database role
# properties (non-owner/non-BYPASSRLS application role, separate privileged
# background and migration roles, forced RLS, auth/identity helper grants, retired OIDC JIT
# absence), migration state/checksums, issuer normalization, server and optional worker probe
# HTTP checks, and (k8s) replica, probe, PDB, rollout strategy, grace-period, and endpoint
# readiness.
#
# Usage:
#   scripts/validate-production-deployment.sh [options]
#
# Options:
#   --mode env|k8s|compose     Configuration source (default: env)
#   --env-file FILE            Load KEY=VALUE deployment env (mode env)
#   --k8s-namespace NS         Kubernetes namespace (mode k8s)
#   --k8s-release RELEASE      Helm release name (mode k8s)
#   --compose-file FILE        Compose file (mode compose, default: docker-compose.yml)
#   --server-url URL           Server base URL for HTTP checks
#                              (default: $MA_BASE_URL or http://127.0.0.1:8080)
#   --worker-probe-url URL     Worker probe listener base URL (/healthz, /readyz, /metrics);
#                              https or loopback http (for port-forward tunnels)
#   --worker-base-url URL      Worker --base-url when not inferred (mode env)
#   --worker-environment-id ID Worker --environment-id when not inferred (mode env)
#   --migrations-dir DIR       Expected migrations directory (default: repository migrations/)
#   --skip-database            Skip database role/migration checks
#   --skip-http                Skip HTTP health/readiness checks (server and worker)
#   --static                   Alias for --skip-database --skip-http
#   --output FILE              Write the evidence report to FILE as well as stdout
#   -h, --help                 Show this help
#
# Environment:
#   PG_DOCKER_CONTAINER        Optional container used with `docker exec` when
#                              local psql is unavailable (like scripts/backup-postgres.sh).
#
# Secrets are read only to verify presence/connectivity; they are never printed.
# Exit status is 0 only when every executed check passes.

set -euo pipefail

script_dir="$(cd "$(dirname "$0")" && pwd)"
repo_root="$(cd "$script_dir/.." && pwd)"

usage() {
  sed -n '2,41p' "$0"
}

mode="env"
env_file=""
k8s_namespace=""
k8s_release=""
compose_file="docker-compose.yml"
server_url="${MA_BASE_URL:-}"
worker_probe_url=""
worker_base_url="${WORKER_BASE_URL:-}"
worker_environment_id="${WORKER_ENVIRONMENT_ID:-}"
migrations_dir="$repo_root/migrations"
skip_database=false
skip_http=false
output_file=""

while [ "$#" -gt 0 ]; do
  case "$1" in
    --mode)
      [ "$#" -ge 2 ] || { echo "--mode requires a value" >&2; exit 2; }
      mode="$2"
      shift 2
      ;;
    --env-file)
      [ "$#" -ge 2 ] || { echo "--env-file requires a value" >&2; exit 2; }
      env_file="$2"
      shift 2
      ;;
    --k8s-namespace)
      [ "$#" -ge 2 ] || { echo "--k8s-namespace requires a value" >&2; exit 2; }
      k8s_namespace="$2"
      shift 2
      ;;
    --k8s-release)
      [ "$#" -ge 2 ] || { echo "--k8s-release requires a value" >&2; exit 2; }
      k8s_release="$2"
      shift 2
      ;;
    --compose-file)
      [ "$#" -ge 2 ] || { echo "--compose-file requires a value" >&2; exit 2; }
      compose_file="$2"
      shift 2
      ;;
    --server-url)
      [ "$#" -ge 2 ] || { echo "--server-url requires a value" >&2; exit 2; }
      server_url="$2"
      shift 2
      ;;
    --worker-probe-url)
      [ "$#" -ge 2 ] || { echo "--worker-probe-url requires a value" >&2; exit 2; }
      worker_probe_url="$2"
      shift 2
      ;;
    --worker-base-url)
      [ "$#" -ge 2 ] || { echo "--worker-base-url requires a value" >&2; exit 2; }
      worker_base_url="$2"
      shift 2
      ;;
    --worker-environment-id)
      [ "$#" -ge 2 ] || { echo "--worker-environment-id requires a value" >&2; exit 2; }
      worker_environment_id="$2"
      shift 2
      ;;
    --migrations-dir)
      [ "$#" -ge 2 ] || { echo "--migrations-dir requires a value" >&2; exit 2; }
      migrations_dir="$2"
      shift 2
      ;;
    --skip-database)
      skip_database=true
      shift
      ;;
    --skip-http)
      skip_http=true
      shift
      ;;
    --static)
      skip_database=true
      skip_http=true
      shift
      ;;
    --output)
      [ "$#" -ge 2 ] || { echo "--output requires a value" >&2; exit 2; }
      output_file="$2"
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

case "$mode" in
  env|k8s|compose) ;;
  *)
    echo "--mode must be env, k8s, or compose" >&2
    exit 2
    ;;
esac

if [ "$mode" = "k8s" ]; then
  if [ -z "$k8s_namespace" ] || [ -z "$k8s_release" ]; then
    echo "--mode k8s requires --k8s-namespace and --k8s-release" >&2
    exit 2
  fi
fi
if [ "$mode" = "env" ] && [ -n "$env_file" ] && [ ! -f "$env_file" ]; then
  echo "env file not found: $env_file" >&2
  exit 2
fi
if [ "$mode" = "compose" ] && [ ! -f "$compose_file" ]; then
  echo "compose file not found: $compose_file" >&2
  exit 2
fi

if ! command -v python3 >/dev/null 2>&1; then
  echo "python3 is required" >&2
  exit 1
fi

tmpdir="$(mktemp -d)"
cleanup() {
  rm -rf "$tmpdir"
}
trap cleanup EXIT

pass_count=0
fail_count=0
skip_count=0

if [ -n "$output_file" ]; then
  mkdir -p "$(dirname "$output_file")"
  : > "$output_file"
fi

report_line() {
  printf '%s\n' "$*"
  if [ -n "$output_file" ]; then
    printf '%s\n' "$*" >> "$output_file"
  fi
}
record_pass() {
  pass_count=$((pass_count + 1))
  report_line "PASS [$1] $2"
}
record_fail() {
  fail_count=$((fail_count + 1))
  report_line "FAIL [$1] $2"
}
record_skip() {
  skip_count=$((skip_count + 1))
  report_line "SKIP [$1] $2"
}

cfg_get() {
  printenv "$1" 2>/dev/null || true
}

# Export KEY=value lines from an env file without sourcing shell code.
# Values from the file replace any pre-existing process environment values.
load_env_file() {
  local file="$1" line key value
  while IFS= read -r line || [ -n "$line" ]; do
    line="${line%$'\r'}"
    case "$line" in
      ''|'#'*) continue ;;
    esac
    case "$line" in
      export\ *) line="${line#export }" ;;
    esac
    case "$line" in
      *=*) ;;
      *) continue ;;
    esac
    key="${line%%=*}"
    value="${line#*=}"
    key="$(printf '%s' "$key" | tr -d '[:space:]')"
    case "$key" in
      ''|*[!A-Za-z0-9_]*) continue ;;
    esac
    if [ "${#value}" -ge 2 ]; then
      case "$value" in
        \"*\") value="${value:1:${#value}-2}" ;;
        \'*\') value="${value:1:${#value}-2}" ;;
      esac
    fi
    export "${key}=${value}"
  done < "$file"
}

trim() {
  printf '%s' "$1" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//'
}

is_https_url() {
  local value="$1"
  [ -n "$value" ] || return 1
  python3 - "$value" <<'PY'
import sys, urllib.parse
try:
    u = urllib.parse.urlsplit(sys.argv[1])
except Exception:
    sys.exit(1)
ok = (
    u.scheme == "https"
    and bool(u.hostname)
    and not u.username
    and u.password is None
    and not u.query
    and not u.fragment
)
sys.exit(0 if ok else 1)
PY
}

is_postgres_url() {
  case "$1" in
    postgres://*|postgresql://*) return 0 ;;
    *) return 1 ;;
  esac
}

image_is_pinned() {
  local image="$1"
  case "$image" in
    *@sha256:*) return 0 ;;
  esac
  local last="${image##*/}"
  case "$last" in
    *:latest) return 1 ;;
    *:*)
      local tag="${last##*:}"
      [ -n "$tag" ] && [ "$tag" != "latest" ]
      ;;
    *) return 1 ;;
  esac
}

git_commit="unknown"
if git -C "$repo_root" rev-parse --verify HEAD >/dev/null 2>&1; then
  git_commit="$(git -C "$repo_root" rev-parse HEAD)"
fi

report_line "Runtide production deployment validation"
report_line "timestamp=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
report_line "mode=$mode"
report_line "git_commit=$git_commit"

load_configuration() {
  if [ "$mode" = "env" ]; then
    if [ -n "$env_file" ]; then
      load_env_file "$env_file"
      report_line "config_source=env-file"
    else
      report_line "config_source=process-environment"
    fi
    return
  fi

  if [ "$mode" = "compose" ]; then
    if ! command -v docker >/dev/null 2>&1; then
      record_fail "compose" "docker CLI is required for compose mode"
      return
    fi
    if ! docker compose version >/dev/null 2>&1; then
      record_fail "compose" "docker compose plugin is required for compose mode"
      return
    fi
    local -a compose_args=(docker compose -f "$compose_file")
    local profile_name
    while IFS= read -r profile_name; do
      [ -n "$profile_name" ] || continue
      compose_args+=(--profile "$profile_name")
    done < <(docker compose -f "$compose_file" config --profiles 2>/dev/null || true)
    if ! "${compose_args[@]}" config --format json >"$tmpdir/compose.json" 2>"$tmpdir/compose.err"; then
      record_fail "compose" "docker compose config failed for $compose_file"
      return
    fi
    python3 - "$tmpdir/compose.json" "$tmpdir/compose.env" <<'PY'
import json, re, sys

source, target = sys.argv[1], sys.argv[2]
with open(source, encoding="utf-8") as handle:
    config = json.load(handle)
services = config.get("services", {})

def service_env(service):
    result = {}
    env = service.get("environment") or {}
    if isinstance(env, dict):
        for key, value in env.items():
            result[key] = "" if value is None else str(value)
    elif isinstance(env, list):
        for item in env:
            if "=" in item:
                key, value = item.split("=", 1)
                result[key] = value
    return result

def service_args(service):
    args = []
    for key in ("command", "entrypoint"):
        value = service.get(key)
        if isinstance(value, list):
            args.extend(str(part) for part in value)
        elif isinstance(value, str):
            args.extend(value.split())
    return args

env = {}
for name in ("server", "worker"):
    service = services.get(name)
    if not isinstance(service, dict):
        continue
    for key, value in service_env(service).items():
        env[key] = value

worker = services.get("worker") or {}
args = service_args(worker)
for index, arg in enumerate(args):
    if arg == "--base-url" and index + 1 < len(args):
        env["WORKER_BASE_URL"] = args[index + 1]
    elif arg.startswith("--base-url="):
        env["WORKER_BASE_URL"] = arg.split("=", 1)[1]
    elif arg == "--environment-id" and index + 1 < len(args):
        env["WORKER_ENVIRONMENT_ID"] = args[index + 1]
    elif arg.startswith("--environment-id="):
        env["WORKER_ENVIRONMENT_ID"] = arg.split("=", 1)[1]

runtime_socket = "false"
for volume in worker.get("volumes") or []:
    text = json.dumps(volume) if not isinstance(volume, str) else volume
    if ".sock" in text:
        runtime_socket = "true"
        break
env["WORKER_RUNTIME_SOCKET"] = runtime_socket

with open(target, "w", encoding="utf-8") as handle:
    for key in sorted(env):
        if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", key):
            continue
        value = env[key].replace("\r", "").replace("\n", " ")
        handle.write(f"{key}={value}\n")
PY
    load_env_file "$tmpdir/compose.env"
    report_line "config_source=compose:$compose_file"
    return
  fi

  # mode == k8s
  if ! command -v kubectl >/dev/null 2>&1; then
    record_fail "k8s" "kubectl is required for k8s mode"
    return
  fi
  if ! kubectl -n "$k8s_namespace" get deploy -l "app.kubernetes.io/instance=$k8s_release" -o name >/dev/null 2>"$tmpdir/kubectl.err"; then
    record_fail "k8s" "cannot list deployments in namespace $k8s_namespace"
    return
  fi

  find_deployment() {
    local component="$1"
    kubectl -n "$k8s_namespace" get deploy \
      -l "app.kubernetes.io/instance=$k8s_release,app.kubernetes.io/component=$component" \
      -o json >"$tmpdir/$component-deploys.json" 2>/dev/null || return 1
    python3 - "$tmpdir/$component-deploys.json" <<'PY'
import json, sys
try:
    with open(sys.argv[1], encoding="utf-8") as handle:
        data = json.load(handle)
except Exception:
    sys.exit(1)
items = data.get("items", [])
if len(items) != 1:
    sys.exit(1)
print(items[0]["metadata"]["name"])
PY
  }

  server_deploy_name="$(find_deployment server || true)"
  worker_deploy_name="$(find_deployment worker || true)"
  if [ -z "$server_deploy_name" ]; then
    record_fail "k8s" "expected one server Deployment labeled app.kubernetes.io/instance=$k8s_release,app.kubernetes.io/component=server"
  else
    kubectl -n "$k8s_namespace" get deploy "$server_deploy_name" -o json >"$tmpdir/server-deploy.json"
  fi
  if [ -z "$worker_deploy_name" ]; then
    record_fail "k8s" "expected one worker Deployment labeled app.kubernetes.io/instance=$k8s_release,app.kubernetes.io/component=worker"
  else
    kubectl -n "$k8s_namespace" get deploy "$worker_deploy_name" -o json >"$tmpdir/worker-deploy.json"
  fi
  if [ -z "$server_deploy_name" ] || [ -z "$worker_deploy_name" ]; then
    return
  fi

  mkdir -p "$tmpdir/k8s"
  python3 - "$tmpdir/server-deploy.json" "$tmpdir/worker-deploy.json" <<'PY' >"$tmpdir/refs.txt"
import json, sys
refs = set()
for path in sys.argv[1:3]:
    with open(path, encoding="utf-8") as handle:
        dep = json.load(handle)
    spec = dep.get("spec", {}).get("template", {}).get("spec", {})
    for container in spec.get("containers", []):
        for source in container.get("envFrom", []) or []:
            cm = source.get("configMapRef")
            if cm and cm.get("name"):
                refs.add(("configmap", cm["name"]))
            secret = source.get("secretRef")
            if secret and secret.get("name"):
                refs.add(("secret", secret["name"]))
        for entry in container.get("env", []) or []:
            value_from = entry.get("valueFrom") or {}
            cm = value_from.get("configMapKeyRef")
            if cm and cm.get("name"):
                refs.add(("configmap", cm["name"]))
            secret = value_from.get("secretKeyRef")
            if secret and secret.get("name"):
                refs.add(("secret", secret["name"]))
    for volume in spec.get("volumes", []) or []:
        secret = volume.get("secret")
        if secret and secret.get("secretName"):
            refs.add(("secret", secret["secretName"]))
for kind, name in sorted(refs):
    print(f"{kind}\t{name}")
PY
  while IFS=$'\t' read -r kind name; do
    [ -n "$kind" ] || continue
    safe="${name//[^A-Za-z0-9_.-]/_}"
    if [ "$kind" = "configmap" ]; then
      if ! kubectl -n "$k8s_namespace" get configmap "$name" -o json >"$tmpdir/k8s/cm-$safe.json" 2>/dev/null; then
        record_fail "k8s" "referenced ConfigMap $name not found"
      fi
    else
      if ! kubectl -n "$k8s_namespace" get secret "$name" -o json >"$tmpdir/k8s/secret-$safe.json" 2>/dev/null; then
        record_fail "k8s" "referenced Secret $name not found"
      fi
    fi
  done <"$tmpdir/refs.txt"

  python3 - "$tmpdir/server-deploy.json" "$tmpdir/worker-deploy.json" "$tmpdir/k8s" "$tmpdir/k8s.env" <<'PY'
import base64, glob, json, os, re, sys

server_path, worker_path, obj_dir, target = sys.argv[1:5]
configmaps = {}
secrets = {}

for path in glob.glob(os.path.join(obj_dir, "*.json")):
    try:
        with open(path, encoding="utf-8") as handle:
            obj = json.load(handle)
    except Exception:
        continue
    kind = obj.get("kind")
    name = (obj.get("metadata") or {}).get("name")
    if kind == "ConfigMap":
        configmaps[name] = {k: ("" if v is None else str(v)) for k, v in (obj.get("data") or {}).items()}
    elif kind == "Secret":
        decoded = {}
        for key, value in (obj.get("data") or {}).items():
            try:
                decoded[key] = base64.b64decode(value).decode("utf-8", "replace")
            except Exception:
                decoded[key] = ""
        secrets[name] = decoded

env = {}
referenced_secrets = set()
referenced_configmaps = set()

def load_deployment(path):
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)

def container_of(dep):
    spec = dep.get("spec", {}).get("template", {}).get("spec", {})
    containers = spec.get("containers") or []
    return spec, (containers[0] if containers else {})

def collect_refs(dep):
    spec, container = container_of(dep)
    for source in container.get("envFrom", []) or []:
        if (source.get("configMapRef") or {}).get("name"):
            referenced_configmaps.add(source["configMapRef"]["name"])
        if (source.get("secretRef") or {}).get("name"):
            referenced_secrets.add(source["secretRef"]["name"])
    for entry in container.get("env", []) or []:
        value_from = entry.get("valueFrom") or {}
        if (value_from.get("configMapKeyRef") or {}).get("name"):
            referenced_configmaps.add(value_from["configMapKeyRef"]["name"])
        if (value_from.get("secretKeyRef") or {}).get("name"):
            referenced_secrets.add(value_from["secretKeyRef"]["name"])

server = load_deployment(server_path)
worker = load_deployment(worker_path)
collect_refs(server)
collect_refs(worker)

for name in referenced_configmaps:
    for key, value in configmaps.get(name, {}).items():
        env[key] = value
for name in referenced_secrets:
    for key, value in secrets.get(name, {}).items():
        env.setdefault(key, value)

def apply_env(dep):
    spec, container = container_of(dep)
    for source in container.get("envFrom", []) or []:
        cm = source.get("configMapRef")
        if cm:
            for key, value in configmaps.get(cm.get("name"), {}).items():
                env[key] = value
        secret = source.get("secretRef")
        if secret:
            for key, value in secrets.get(secret.get("name"), {}).items():
                env[key] = value
    for entry in container.get("env", []) or []:
        key = entry.get("name")
        if not key:
            continue
        if "value" in entry and entry.get("value") is not None:
            env[key] = str(entry["value"])
            continue
        value_from = entry.get("valueFrom") or {}
        cm = value_from.get("configMapKeyRef")
        if cm:
            value = configmaps.get(cm.get("name"), {}).get(cm.get("key"))
            if value is not None:
                env[key] = value
        secret = value_from.get("secretKeyRef")
        if secret:
            value = secrets.get(secret.get("name"), {}).get(secret.get("key"))
            if value is not None:
                env[key] = value

apply_env(server)
apply_env(worker)

_, worker_container = container_of(worker)
args = worker_container.get("args") or []
for index, arg in enumerate(args):
    if arg == "--base-url" and index + 1 < len(args):
        env["WORKER_BASE_URL"] = args[index + 1]
    elif arg.startswith("--base-url="):
        env["WORKER_BASE_URL"] = arg.split("=", 1)[1]
    elif arg == "--environment-id" and index + 1 < len(args):
        env["WORKER_ENVIRONMENT_ID"] = args[index + 1]
    elif arg.startswith("--environment-id="):
        env["WORKER_ENVIRONMENT_ID"] = arg.split("=", 1)[1]

with open(target, "w", encoding="utf-8") as handle:
    for key in sorted(env):
        if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", key):
            continue
        value = env[key].replace("\r", "").replace("\n", " ")
        handle.write(f"{key}={value}\n")
PY
  load_env_file "$tmpdir/k8s.env"
  report_line "config_source=k8s:$k8s_namespace/$k8s_release"

  # Collect structural facts from Kubernetes objects for rollout/probe/PDB checks.
  kubectl -n "$k8s_namespace" get pdb -l "app.kubernetes.io/instance=$k8s_release" -o json >"$tmpdir/pdb.json" 2>/dev/null || printf '{"items":[]}\n' >"$tmpdir/pdb.json"
  service_name="$(kubectl -n "$k8s_namespace" get svc \
    -l "app.kubernetes.io/instance=$k8s_release,app.kubernetes.io/component=server" \
    -o json 2>/dev/null | python3 -c 'import json,sys
try:
    data=json.load(sys.stdin); items=data.get("items", [])
    print(items[0]["metadata"]["name"] if items else "")
except Exception:
    print("")' || true)"
  if [ -n "$service_name" ] && kubectl -n "$k8s_namespace" get endpoints "$service_name" -o json >"$tmpdir/endpoints.json" 2>/dev/null; then
    :
  else
    printf '{"subsets":[]}\n' >"$tmpdir/endpoints.json"
  fi

  python3 - "$tmpdir/server-deploy.json" "$tmpdir/worker-deploy.json" "$tmpdir/pdb.json" "$tmpdir/endpoints.json" "$tmpdir/k8s.facts" <<'PY'
import json, sys

server_path, worker_path, pdb_path, endpoints_path, target = sys.argv[1:6]

def load(path, default):
    try:
        with open(path, encoding="utf-8") as handle:
            return json.load(handle)
    except Exception:
        return default

facts = {}

def deployment_facts(dep, prefix):
    spec = dep.get("spec") or {}
    template = (spec.get("template") or {}).get("spec") or {}
    containers = template.get("containers") or []
    container = containers[0] if containers else {}
    status = dep.get("status") or {}
    strategy = spec.get("strategy") or {}
    rolling = strategy.get("rollingUpdate") or {}
    security = template.get("securityContext") or {}
    container_security = container.get("securityContext") or {}
    facts[f"{prefix}_REPLICAS"] = str(spec.get("replicas", 1))
    facts[f"{prefix}_READY_REPLICAS"] = str(status.get("readyReplicas", 0))
    facts[f"{prefix}_AVAILABLE_REPLICAS"] = str(status.get("availableReplicas", 0))
    facts[f"{prefix}_UPDATED_REPLICAS"] = str(status.get("updatedReplicas", 0))
    facts[f"{prefix}_STRATEGY_TYPE"] = str(strategy.get("type", ""))
    facts[f"{prefix}_MAX_UNAVAILABLE"] = str(rolling.get("maxUnavailable", ""))
    facts[f"{prefix}_MAX_SURGE"] = str(rolling.get("maxSurge", ""))
    facts[f"{prefix}_GRACE"] = str(template.get("terminationGracePeriodSeconds", 30))
    facts[f"{prefix}_AUTOMOUNT"] = str(template.get("automountServiceAccountToken", True)).lower()
    facts[f"{prefix}_POD_RUN_AS_NON_ROOT"] = str(bool(security.get("runAsNonRoot"))).lower()
    facts[f"{prefix}_CONTAINER_READ_ONLY_ROOTFS"] = str(bool(container_security.get("readOnlyRootFilesystem"))).lower()
    facts[f"{prefix}_IMAGE"] = str(container.get("image", ""))
    for probe, fact_name in (
        ("startupProbe", "STARTUP"),
        ("livenessProbe", "LIVENESS"),
        ("readinessProbe", "READINESS"),
    ):
        facts[f"{prefix}_HAS_{fact_name}_PROBE"] = "true" if container.get(probe) else "false"
    volumes = template.get("volumes") or []
    socket = "false"
    for volume in volumes:
        host_path = volume.get("hostPath") or {}
        if ".sock" in str(host_path.get("path", "")):
            socket = "true"
            break
    facts[f"{prefix}_RUNTIME_SOCKET"] = socket

deployment_facts(load(server_path, {}), "SERVER")
deployment_facts(load(worker_path, {}), "WORKER")

pdb_doc = load(pdb_path, {"items": []})
for item in pdb_doc.get("items", []) or []:
    labels = (item.get("metadata") or {}).get("labels") or {}
    component = labels.get("app.kubernetes.io/component")
    if component in ("server", "worker"):
        key = component.upper()
        facts[f"{key}_PDB"] = "true"
        spec = item.get("spec") or {}
        if "minAvailable" in spec:
            facts[f"{key}_PDB_MIN_AVAILABLE"] = str(spec["minAvailable"])
        if "maxUnavailable" in spec:
            facts[f"{key}_PDB_MAX_UNAVAILABLE"] = str(spec["maxUnavailable"])

endpoints = load(endpoints_path, {"subsets": []})
addresses = 0
for subset in endpoints.get("subsets", []) or []:
    addresses += len(subset.get("addresses", []) or [])
facts["SERVER_ENDPOINTS"] = str(addresses)

with open(target, "w", encoding="utf-8") as handle:
    for key in sorted(facts):
        value = facts[key].replace("\r", "").replace("\n", " ")
        handle.write(f"{key}={value}\n")
PY
  load_env_file "$tmpdir/k8s.facts"
}

load_configuration

# ------------------------------- server configuration -----------------------
check_server_profile() {
  local profile kms vault_addr transit_key blob endpoint bucket region access secret
  local db background migrate oidc_issuer oidc_audience oidc_jwks log_format

  profile="$(trim "$(cfg_get MA_DEPLOYMENT_PROFILE)")"
  if [ "$profile" = "production" ]; then
    record_pass "server-config" "MA_DEPLOYMENT_PROFILE=production"
  else
    record_fail "server-config" "MA_DEPLOYMENT_PROFILE must be production (got '${profile:-unset}')"
  fi

  if [ "$(trim "$(cfg_get MA_AUTO_MIGRATE)")" = "true" ]; then
    record_fail "server-config" "MA_AUTO_MIGRATE must be false in production; run ma-server migrate separately"
  else
    record_pass "server-config" "MA_AUTO_MIGRATE is disabled"
  fi

  kms="$(trim "$(cfg_get MA_KMS_PROVIDER)")"
  if [ "$kms" = "vault" ]; then
    record_pass "server-config" "MA_KMS_PROVIDER=vault"
  else
    record_fail "server-config" "MA_KMS_PROVIDER must be vault in production (got '${kms:-unset}')"
  fi

  vault_addr="$(trim "$(cfg_get MA_VAULT_ADDR)")"
  if is_https_url "$vault_addr"; then
    record_pass "server-config" "MA_VAULT_ADDR uses https"
  else
    record_fail "server-config" "MA_VAULT_ADDR must be a valid https URL in production"
  fi

  transit_key="$(trim "$(cfg_get MA_VAULT_TRANSIT_KEY)")"
  if [ -n "$transit_key" ]; then
    record_pass "server-config" "MA_VAULT_TRANSIT_KEY is set"
  else
    record_fail "server-config" "MA_VAULT_TRANSIT_KEY is required for Vault Transit KMS"
  fi

  if [ -n "$(cfg_get MA_VAULT_TOKEN)" ]; then
    record_pass "server-config" "MA_VAULT_TOKEN is set"
  else
    record_fail "server-config" "MA_VAULT_TOKEN is required for Vault Transit KMS"
  fi

  blob="$(trim "$(cfg_get MA_BLOB_BACKEND)")"
  if [ "$blob" = "s3" ]; then
    record_pass "server-config" "MA_BLOB_BACKEND=s3"
  else
    record_fail "server-config" "MA_BLOB_BACKEND must be s3 in production (got '${blob:-unset}')"
  fi

  endpoint="$(trim "$(cfg_get MA_S3_ENDPOINT)")"
  if is_https_url "$endpoint"; then
    record_pass "server-config" "MA_S3_ENDPOINT uses https"
  else
    record_fail "server-config" "MA_S3_ENDPOINT must be a valid https URL in production"
  fi

  bucket="$(trim "$(cfg_get MA_S3_BUCKET)")"
  region="$(trim "$(cfg_get MA_S3_REGION)")"
  if [ -n "$bucket" ] && [ -n "$region" ]; then
    record_pass "server-config" "MA_S3_BUCKET and MA_S3_REGION are set"
  else
    record_fail "server-config" "MA_S3_BUCKET and MA_S3_REGION are required for S3 blobs"
  fi

  access="$(cfg_get MA_S3_ACCESS_KEY_ID)"
  secret="$(cfg_get MA_S3_SECRET_ACCESS_KEY)"
  if [ -n "$access" ] && [ -n "$secret" ]; then
    record_pass "server-config" "MA_S3_ACCESS_KEY_ID and MA_S3_SECRET_ACCESS_KEY are set"
  else
    record_fail "server-config" "MA_S3_ACCESS_KEY_ID and MA_S3_SECRET_ACCESS_KEY are required for S3 blobs"
  fi

  db="$(cfg_get MA_DATABASE_URL)"
  background="$(cfg_get MA_DATABASE_BACKGROUND_URL)"
  migrate="$(cfg_get MA_DATABASE_MIGRATE_URL)"
  if is_postgres_url "$db"; then
    record_pass "server-config" "MA_DATABASE_URL is a postgres URL"
  else
    record_fail "server-config" "MA_DATABASE_URL must be a postgres:// or postgresql:// URL"
  fi
  if is_postgres_url "$background"; then
    if [ "$background" = "$db" ]; then
      record_fail "server-config" "MA_DATABASE_BACKGROUND_URL must be a separate privileged role, not MA_DATABASE_URL"
    else
      record_pass "server-config" "MA_DATABASE_BACKGROUND_URL is set and distinct from MA_DATABASE_URL"
    fi
  else
    record_fail "server-config" "MA_DATABASE_BACKGROUND_URL is required in production (separate privileged role)"
  fi
  if is_postgres_url "$migrate"; then
    if [ "$migrate" = "$db" ]; then
      record_fail "server-config" "MA_DATABASE_MIGRATE_URL must be a privileged schema-owner/BYPASSRLS role, not MA_DATABASE_URL"
    else
      record_pass "server-config" "MA_DATABASE_MIGRATE_URL is set and distinct from MA_DATABASE_URL"
    fi
  else
    record_fail "server-config" "MA_DATABASE_MIGRATE_URL is required for pre-deploy migrations in production"
  fi

  oidc_issuer="$(trim "$(cfg_get MA_OIDC_ISSUER)")"
  oidc_audience="$(trim "$(cfg_get MA_OIDC_AUDIENCE)")"
  oidc_jwks="$(trim "$(cfg_get MA_OIDC_JWKS_URI)")"
  if [ -z "$oidc_issuer" ] && [ -z "$oidc_audience" ] && [ -z "$oidc_jwks" ]; then
    record_pass "server-config" "OIDC disabled (all three OIDC settings unset)"
  elif [ -n "$oidc_issuer" ] && [ -n "$oidc_audience" ] && [ -n "$oidc_jwks" ]; then
    case "$oidc_jwks" in
      http://*|https://*) record_pass "server-config" "OIDC issuer/audience/JWKS are all set" ;;
      *) record_fail "server-config" "MA_OIDC_JWKS_URI must be an http or https URL" ;;
    esac
  else
    record_fail "server-config" "MA_OIDC_ISSUER, MA_OIDC_AUDIENCE, and MA_OIDC_JWKS_URI must be set together"
  fi

  log_format="$(trim "$(cfg_get MA_LOG_FORMAT)")"
  case "$log_format" in
    ''|text|json) record_pass "server-config" "MA_LOG_FORMAT is valid (${log_format:-default})" ;;
    *) record_fail "server-config" "MA_LOG_FORMAT must be text or json (got '$log_format')" ;;
  esac
}

# ------------------------------- worker configuration -----------------------
check_worker_profile() {
  local profile provider image runtime egress base_url env_id env_key cpu memory pids socket

  profile="$(trim "$(cfg_get MA_DEPLOYMENT_PROFILE)")"
  if [ "$profile" = "production" ]; then
    record_pass "worker-config" "MA_DEPLOYMENT_PROFILE=production"
  else
    record_fail "worker-config" "MA_DEPLOYMENT_PROFILE must be production (got '${profile:-unset}')"
  fi

  provider="$(trim "$(cfg_get MA_SANDBOX_PROVIDER)")"
  if [ "$provider" = "container" ] || [ "$provider" = "kubernetes" ]; then
    record_pass "worker-config" "MA_SANDBOX_PROVIDER=$provider"
  else
    record_fail "worker-config" "MA_SANDBOX_PROVIDER must be container or kubernetes in production (got '${provider:-unset}')"
  fi

  if [ "$provider" = "kubernetes" ]; then
    kube_image="$(trim "$(cfg_get MA_SANDBOX_KUBERNETES_IMAGE)")"
    if [ -z "$kube_image" ]; then
      record_fail "worker-config" "MA_SANDBOX_KUBERNETES_IMAGE is required for the kubernetes sandbox"
    elif image_is_pinned "$kube_image"; then
      record_pass "worker-config" "MA_SANDBOX_KUBERNETES_IMAGE is pinned"
    else
      record_fail "worker-config" "MA_SANDBOX_KUBERNETES_IMAGE must use an explicit tag or digest, not :latest or an implicit tag"
    fi
    kube_namespace="$(trim "$(cfg_get MA_SANDBOX_KUBERNETES_NAMESPACE)")"
    if [ -n "$kube_namespace" ]; then
      record_pass "worker-config" "MA_SANDBOX_KUBERNETES_NAMESPACE is set"
    else
      record_fail "worker-config" "MA_SANDBOX_KUBERNETES_NAMESPACE is required for the kubernetes sandbox"
    fi
    kube_volume="$(trim "$(cfg_get MA_SANDBOX_KUBERNETES_WORK_VOLUME)")"
    case "$kube_volume" in
      pvc:?*|hostPath:/?*) record_pass "worker-config" "MA_SANDBOX_KUBERNETES_WORK_VOLUME is set" ;;
      *) record_fail "worker-config" "MA_SANDBOX_KUBERNETES_WORK_VOLUME must be pvc:<claim> or hostPath:<absolute path>" ;;
    esac
    kube_ack="$(trim "$(cfg_get MA_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED)")"
    if [ "$kube_ack" = "true" ]; then
      record_pass "worker-config" "kubernetes quota/NetworkPolicy acknowledgement is set"
    else
      record_fail "worker-config" "MA_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED must be true for the kubernetes sandbox (ADR 0043)"
    fi
  else
    image="$(trim "$(cfg_get MA_SANDBOX_CONTAINER_IMAGE)")"
    if [ -z "$image" ]; then
      record_fail "worker-config" "MA_SANDBOX_CONTAINER_IMAGE is required for the container sandbox"
    elif image_is_pinned "$image"; then
      record_pass "worker-config" "MA_SANDBOX_CONTAINER_IMAGE is pinned"
    else
      record_fail "worker-config" "MA_SANDBOX_CONTAINER_IMAGE must use an explicit tag or digest, not :latest or an implicit tag"
    fi

    runtime="$(trim "$(cfg_get MA_SANDBOX_CONTAINER_RUNTIME)")"
    [ -n "$runtime" ] || runtime="docker"
    case "$runtime" in
      docker|podman|/*) record_pass "worker-config" "MA_SANDBOX_CONTAINER_RUNTIME=$runtime" ;;
      *) record_fail "worker-config" "MA_SANDBOX_CONTAINER_RUNTIME must be docker, podman, or an absolute path" ;;
    esac
    socket="$(trim "$(cfg_get WORKER_RUNTIME_SOCKET)")"
    if [ "$runtime" = "docker" ]; then
      if [ "$socket" = "true" ]; then
        record_pass "worker-config" "container runtime socket is mounted for docker"
      elif [ -z "$socket" ]; then
        record_skip "worker-config" "runtime socket wiring is not observable in env mode; verify the Docker socket is mounted in the target"
      else
        record_fail "worker-config" "container runtime=docker requires a mounted runtime socket (worker.runtimeSocket.enabled=true or compose socket volume)"
      fi
    fi
  fi

  egress="$(trim "$(cfg_get MA_SANDBOX_CONTAINER_EGRESS)")"
  if [ -z "$egress" ] || [ "$egress" = "none" ]; then
    record_pass "worker-config" "MA_SANDBOX_CONTAINER_EGRESS=none"
  else
    record_fail "worker-config" "MA_SANDBOX_CONTAINER_EGRESS must be none (got '$egress')"
  fi

  cpu="$(trim "$(cfg_get MA_SANDBOX_CONTAINER_CPUS)")"
  memory="$(trim "$(cfg_get MA_SANDBOX_CONTAINER_MEMORY_MB)")"
  pids="$(trim "$(cfg_get MA_SANDBOX_CONTAINER_PIDS_LIMIT)")"
  if [ -z "$cpu" ] || python3 -c 'import sys
try:
    v = float(sys.argv[1])
    sys.exit(0 if v > 0 else 1)
except Exception:
    sys.exit(1)' "$cpu"; then
    record_pass "worker-config" "container sandbox CPU limit is valid"
  else
    record_fail "worker-config" "MA_SANDBOX_CONTAINER_CPUS must be a positive number"
  fi
  if [ -z "$memory" ] || [[ "$memory" =~ ^[0-9]+$ && "$memory" -gt 0 ]]; then
    record_pass "worker-config" "container sandbox memory limit is valid"
  else
    record_fail "worker-config" "MA_SANDBOX_CONTAINER_MEMORY_MB must be a positive integer"
  fi
  if [ -z "$pids" ] || [[ "$pids" =~ ^[0-9]+$ && "$pids" -gt 0 ]]; then
    record_pass "worker-config" "container sandbox PID limit is valid"
  else
    record_fail "worker-config" "MA_SANDBOX_CONTAINER_PIDS_LIMIT must be a positive integer"
  fi

  base_url="$worker_base_url"
  if [ -z "$base_url" ]; then
    base_url="$(cfg_get WORKER_BASE_URL)"
  fi
  base_url="$(trim "$base_url")"
  if is_https_url "$base_url"; then
    record_pass "worker-config" "worker --base-url uses https"
  elif [ -z "$base_url" ]; then
    record_fail "worker-config" "worker --base-url not found; pass --worker-base-url or use compose/k8s mode"
  else
    record_fail "worker-config" "worker --base-url must be a valid https URL in production"
  fi

  env_id="$worker_environment_id"
  if [ -z "$env_id" ]; then
    env_id="$(cfg_get WORKER_ENVIRONMENT_ID)"
  fi
  env_id="$(trim "$env_id")"
  if [ -z "$env_id" ] || [ "$env_id" = "env_placeholder" ]; then
    record_fail "worker-config" "worker --environment-id must be set to a real environment id"
  elif [[ "$env_id" == env_* && "${#env_id}" -gt 4 ]]; then
    record_pass "worker-config" "worker --environment-id is set"
  else
    record_fail "worker-config" "worker --environment-id must use the env_ prefix"
  fi

  env_key="$(cfg_get MA_WORKER_ENVIRONMENT_KEY)"
  if [ -n "$env_key" ]; then
    record_pass "worker-config" "MA_WORKER_ENVIRONMENT_KEY is set"
  else
    record_fail "worker-config" "MA_WORKER_ENVIRONMENT_KEY is required"
  fi
}

# ------------------------------- database checks ----------------------------
psql_available=false
use_docker=false
if command -v psql >/dev/null 2>&1; then
  psql_available=true
elif [ -n "${PG_DOCKER_CONTAINER:-}" ] && command -v docker >/dev/null 2>&1; then
  psql_available=true
  use_docker=true
fi

psql_query_url() {
  local url="$1" sql="$2"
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
')" || return 1
  (
    eval "$exports"
    if [ "$use_docker" = true ]; then
      local env_args=() name
      for name in PGHOST PGPORT PGUSER PGPASSWORD PGDATABASE PGSSLMODE; do
        if [ -n "${!name:-}" ]; then
          env_args+=(-e "$name")
        fi
      done
      docker exec -i "${env_args[@]}" "$PG_DOCKER_CONTAINER" \
        psql --no-psqlrc -v ON_ERROR_STOP=1 -qAt -c "$sql"
    else
      psql --no-psqlrc -v ON_ERROR_STOP=1 -qAt -c "$sql"
    fi
  )
}

check_database() {
  if [ "$skip_database" = true ]; then
    record_skip "database" "database checks skipped by --skip-database"
    return
  fi
  if [ "$psql_available" != true ]; then
    record_fail "database" "psql not found and PG_DOCKER_CONTAINER is not configured; cannot verify roles/migrations"
    return
  fi

  local app_url background_url migrate_url inspect_url
  app_url="$(cfg_get MA_DATABASE_URL)"
  background_url="$(cfg_get MA_DATABASE_BACKGROUND_URL)"
  migrate_url="$(cfg_get MA_DATABASE_MIGRATE_URL)"
  if ! is_postgres_url "$app_url"; then
    record_fail "database" "cannot run database checks without MA_DATABASE_URL"
    return
  fi
  if ! is_postgres_url "$background_url"; then
    record_fail "database" "cannot verify background role without MA_DATABASE_BACKGROUND_URL"
    return
  fi
  if ! is_postgres_url "$migrate_url"; then
    record_fail "database" "cannot verify migration role without MA_DATABASE_MIGRATE_URL"
    return
  fi

  local app_role background_role migrate_role output
  if ! output="$(psql_query_url "$app_url" "SELECT current_user;" 2>/dev/null)"; then
    record_fail "database" "application database connection failed"
    return
  fi
  app_role="$(trim "$output")"
  record_pass "database" "application role connects (current_user=$app_role)"

  if ! output="$(psql_query_url "$background_url" "SELECT current_user;" 2>/dev/null)"; then
    record_fail "database" "background database connection failed"
    return
  fi
  background_role="$(trim "$output")"
  record_pass "database" "background role connects (current_user=$background_role)"

  if ! output="$(psql_query_url "$migrate_url" "SELECT current_user;" 2>/dev/null)"; then
    record_fail "database" "migration database connection failed"
    return
  fi
  migrate_role="$(trim "$output")"
  record_pass "database" "migration role connects (current_user=$migrate_role)"

  if [ "$app_role" = "$background_role" ]; then
    record_fail "database" "background role must be distinct from the application role"
  else
    record_pass "database" "background role is distinct from the application role"
  fi
  if [ "$app_role" = "$migrate_role" ]; then
    record_fail "database" "migration role must be distinct from the application role"
  else
    record_pass "database" "migration role is distinct from the application role"
  fi

  if ! output="$(psql_query_url "$app_url" "SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = current_user;" 2>/dev/null)"; then
    record_fail "database" "could not inspect application role attributes"
  else
    output="$(trim "$output")"
    if [ "$output" = "f|f" ]; then
      record_pass "database" "application role is not superuser and not BYPASSRLS"
    else
      record_fail "database" "application role must be non-superuser and non-BYPASSRLS (got superuser/bypassrls=$output)"
    fi
  fi

  if ! output="$(psql_query_url "$app_url" "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relkind = 'r' AND pg_get_userbyid(c.relowner) = current_user;" 2>/dev/null)"; then
    record_fail "database" "could not inspect application role table ownership"
  else
    output="$(trim "$output")"
    if [ "$output" = "0" ]; then
      record_pass "database" "application role owns no public tables"
    else
      record_fail "database" "application role must not own application tables (owns $output public tables)"
    fi
  fi

  if ! output="$(psql_query_url "$app_url" "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_attribute a ON a.attrelid = c.oid WHERE n.nspname = 'public' AND c.relkind = 'r' AND a.attname = 'workspace_id' AND NOT a.attisdropped AND NOT (c.relrowsecurity AND c.relforcerowsecurity);" 2>/dev/null)"; then
    record_fail "database" "could not inspect forced RLS state"
  else
    output="$(trim "$output")"
    if [ "$output" = "0" ]; then
      record_pass "database" "all workspace_id tables have forced RLS"
    else
      record_fail "database" "$output workspace_id tables are missing enabled/forced RLS"
    fi
  fi

  if ! output="$(psql_query_url "$app_url" "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relkind = 'r' AND c.relrowsecurity AND c.relforcerowsecurity;" 2>/dev/null)"; then
    record_fail "database" "could not count forced-RLS tables"
  else
    output="$(trim "$output")"
    if [[ "$output" =~ ^[0-9]+$ ]] && [ "$output" -gt 0 ]; then
      record_pass "database" "forced RLS is enabled on $output public tables"
    else
      record_fail "database" "no forced-RLS tables found; migrations may not be applied"
    fi
  fi

  # Five pre-context auth/identity helpers must be executable by the
  # application role after the legacy OIDC JIT helper is dropped.
  if ! output="$(psql_query_url "$app_url" "SELECT has_function_privilege(current_user, 'runtide_authenticate_api_key(bytea)', 'EXECUTE'), has_function_privilege(current_user, 'runtide_authenticate_environment_key(bytea)', 'EXECUTE'), has_function_privilege(current_user, 'runtide_authenticate_session_token(bytea)', 'EXECUTE'), has_function_privilege(current_user, 'runtide_identity_resolve(text,text,text)', 'EXECUTE'), has_function_privilege(current_user, 'runtide_workspace_member_list()', 'EXECUTE');" 2>/dev/null)"; then
    record_fail "database" "auth/identity helper functions are missing or not grantable to the application role"
  else
    output="$(trim "$output")"
    if [ "$output" = "t|t|t|t|t" ]; then
      record_pass "database" "application role can execute pre-context auth and identity helpers"
    else
      record_fail "database" "application role lacks EXECUTE on one or more auth/identity helpers (got $output)"
    fi
  fi

  # Migration 0056 must have dropped and revoked the legacy OIDC JIT helper.
  if ! output="$(psql_query_url "$app_url" "SELECT to_regprocedure('runtide_oidc_principal(text,text,text,text,text)') IS NULL;" 2>/dev/null)"; then
    record_fail "database" "could not inspect retired OIDC JIT helper"
  else
    output="$(trim "$output")"
    if [ "$output" = "t" ]; then
      record_pass "database" "legacy OIDC JIT helper is absent"
    else
      record_fail "database" "legacy OIDC JIT helper runtide_oidc_principal still exists"
    fi
  fi

  if ! output="$(psql_query_url "$app_url" "SELECT count(*) FROM _sqlx_migrations;" 2>/dev/null)"; then
    record_fail "database" "application role cannot read _sqlx_migrations (readyz schema check will fail)"
  else
    record_pass "database" "application role can read _sqlx_migrations"
  fi

  if ! output="$(psql_query_url "$background_url" "SELECT (rolsuper OR rolbypassrls) FROM pg_roles WHERE rolname = current_user;" 2>/dev/null)"; then
    record_fail "database" "could not inspect background role privileges"
  else
    output="$(trim "$output")"
    if [ "$output" = "t" ]; then
      record_pass "database" "background role is superuser or BYPASSRLS"
    else
      record_fail "database" "background role must be superuser or BYPASSRLS for forced-RLS background work"
    fi
  fi

  if ! output="$(psql_query_url "$migrate_url" "SELECT (EXISTS (SELECT 1 FROM pg_roles r WHERE r.rolname = current_user AND (r.rolsuper OR r.rolbypassrls))) OR (EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relkind = 'r' AND pg_get_userbyid(c.relowner) = current_user));" 2>/dev/null)"; then
    record_fail "database" "could not inspect migration role privileges"
  else
    output="$(trim "$output")"
    if [ "$output" = "t" ]; then
      record_pass "database" "migration role is privileged schema owner or BYPASSRLS"
    else
      record_fail "database" "migration role must own the schema or have BYPASSRLS/superuser"
    fi
  fi

  inspect_url="$migrate_url"
  {
    if ! psql_query_url "$inspect_url" "SELECT version, encode(checksum, 'hex'), success FROM _sqlx_migrations ORDER BY version;" >"$tmpdir/migrations.rows" 2>/dev/null; then
      record_fail "database" "could not read _sqlx_migrations for migration verification"
      return
    fi
  }
  local migration_result status detail
  if [ ! -d "$migrations_dir" ]; then
    record_fail "database" "migrations directory not found: $migrations_dir"
    return
  fi
  migration_result="$(python3 - "$migrations_dir" "$tmpdir/migrations.rows" <<'PY'
import hashlib, os, re, sys

migrations_dir, rows_path = sys.argv[1], sys.argv[2]
expected = []
for name in sorted(os.listdir(migrations_dir)):
    match = re.match(r"^(\d+)_.*\.sql$", name)
    if not match:
        continue
    path = os.path.join(migrations_dir, name)
    with open(path, "rb") as handle:
        checksum = hashlib.sha384(handle.read()).hexdigest()
    expected.append((int(match.group(1)), checksum, name))
expected.sort()

applied = []
with open(rows_path, encoding="utf-8") as handle:
    for raw in handle:
        line = raw.strip()
        if not line:
            continue
        parts = line.split("|")
        if len(parts) != 3:
            print(f"FAIL\tmalformed _sqlx_migrations row: {line}")
            sys.exit(0)
        version, checksum, success = parts
        try:
            version_int = int(version)
        except ValueError:
            print(f"FAIL\tmalformed migration version: {version}")
            sys.exit(0)
        applied.append((version_int, checksum.lower(), success, line))

if len(applied) != len(expected):
    print(f"FAIL\texpected {len(expected)} migrations from repository, database has {len(applied)}")
    sys.exit(0)

errors = []
for (exp_version, exp_checksum, name), (version, checksum, success, _) in zip(expected, applied):
    if version != exp_version:
        errors.append(f"version mismatch for {name}: expected {exp_version}, database has {version}")
    elif success != "t":
        errors.append(f"migration {name} is recorded as failed")
    elif checksum != exp_checksum:
        errors.append(f"checksum mismatch for {name}")

if errors:
    print("FAIL\t" + "; ".join(errors[:4]))
else:
    print(f"PASS\t{len(expected)} migrations applied in order with matching checksums")
PY
)"
  status="${migration_result%%$'\t'*}"
  detail="${migration_result#*$'\t'}"
  if [ "$status" = "PASS" ]; then
    record_pass "database" "$detail"
  else
    record_fail "database" "${detail:-migration verification failed}"
  fi

  local oidc_issuer normalized_issuer identity_issuers mismatched issuer
  oidc_issuer="$(printf '%s' "$(cfg_get MA_OIDC_ISSUER)" | sed -e 's/^ *//' -e 's/ *$//')"
  if [ -n "$oidc_issuer" ]; then
    if ! identity_issuers="$(psql_query_url "$inspect_url" "SELECT DISTINCT issuer FROM user_identities ORDER BY issuer;" 2>/dev/null)"; then
      record_skip "database" "OIDC issuer preflight skipped (user_identities not present)"
    else
      normalized_issuer="$oidc_issuer"
      while [ "${normalized_issuer%/}" != "$normalized_issuer" ]; do
        normalized_issuer="${normalized_issuer%/}"
      done
      mismatched=""
      while IFS= read -r issuer; do
        if [ -n "$issuer" ] && [ "$issuer" != "$normalized_issuer" ]; then
          mismatched="${mismatched:+$mismatched, }$issuer"
        fi
      done <<<"$identity_issuers"
      if [ -n "$mismatched" ]; then
        record_fail "database" "OIDC issuer preflight mismatch: migrated identities use $mismatched but MA_OIDC_ISSUER normalizes to $normalized_issuer"
      else
        record_pass "database" "configured OIDC issuer matches migrated user identities"
      fi
    fi
  fi
}

# ------------------------------- HTTP checks --------------------------------
# Shared https/loopback scheme gate and /healthz + /readyz probe used by
# check_http and check_worker_http. Each endpoint passes only on HTTP 200 with
# a body matching its regex; the ready failure note is appended verbatim.
# Returns 1 when the scheme gate rejected the base URL so the caller skips its
# remaining checks.
probe_http() {
  local section="$1" base_url="$2" body_file="$3" health_re="$4" ready_re="$5" ready_fail_msg="$6" url_label="$7"
  local loopback_http_re='^http://(localhost|127\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}|\[::1\])(:[0-9]{1,5})?(/.*)?$'
  if [[ "$base_url" != https://* ]] && ! [[ "$base_url" =~ $loopback_http_re ]]; then
    record_fail "$section" "$url_label must use https in production (loopback http is allowed for port-forward tunnels)"
    return 1
  fi

  local code
  code="$(curl -sS --max-time 5 -o "$body_file" -w '%{http_code}' "$base_url/healthz" 2>/dev/null || true)"
  if [ "$code" = "200" ] && grep -Eq "$health_re" "$body_file" 2>/dev/null; then
    record_pass "$section" "GET /healthz returned 200 ok"
  else
    record_fail "$section" "GET /healthz failed (HTTP ${code:-000})"
  fi

  code="$(curl -sS --max-time 5 -o "$body_file" -w '%{http_code}' "$base_url/readyz" 2>/dev/null || true)"
  if [ "$code" = "200" ] && grep -Eq "$ready_re" "$body_file" 2>/dev/null; then
    record_pass "$section" "GET /readyz returned 200 ready"
  else
    record_fail "$section" "GET /readyz failed (HTTP ${code:-000}); $ready_fail_msg"
  fi
  return 0
}

check_http() {
  if [ "$skip_http" = true ]; then
    record_skip "http" "HTTP checks skipped by --skip-http"
    return
  fi
  if ! command -v curl >/dev/null 2>&1; then
    record_fail "http" "curl is required for HTTP health checks"
    return
  fi
  local base_url body_file="$tmpdir/http.body"
  base_url="$(trim "$server_url")"
  if [ -z "$base_url" ]; then
    base_url="http://127.0.0.1:8080"
  fi
  base_url="${base_url%/}"
  probe_http "http" "$base_url" "$body_file" \
    '"status"[[:space:]]*:[[:space:]]*"ok"' \
    '"status"[[:space:]]*:[[:space:]]*"ready"' \
    'check database connectivity and migration state' \
    "server URL" || return 0

  local metrics_token anonymous_code
  metrics_token="$(cfg_get MA_METRICS_TOKEN)"
  anonymous_code="$(curl -sS --max-time 5 -o /dev/null -w '%{http_code}' "$base_url/metrics" 2>/dev/null || true)"
  if [ -n "$metrics_token" ]; then
    local metrics_code
    printf 'header = "Authorization: Bearer %s"\n' "$metrics_token" >"$tmpdir/curlrc"
    chmod 600 "$tmpdir/curlrc"
    metrics_code="$(curl -sS --max-time 5 -o /dev/null -w '%{http_code}' -K "$tmpdir/curlrc" "$base_url/metrics" 2>/dev/null || true)"
    if [ "$metrics_code" = "200" ]; then
      record_pass "http" "GET /metrics returned 200 with MA_METRICS_TOKEN"
    else
      record_fail "http" "GET /metrics with MA_METRICS_TOKEN failed (HTTP ${metrics_code:-000})"
    fi
    case "${anonymous_code:-000}" in
      401|403)
        record_pass "http" "unauthenticated GET /metrics rejected (HTTP $anonymous_code)"
        ;;
      200)
        record_fail "http" "unauthenticated GET /metrics is readable (HTTP 200) despite MA_METRICS_TOKEN"
        ;;
      *)
        record_fail "http" "unauthenticated GET /metrics did not return 401/403 (HTTP ${anonymous_code:-000})"
        ;;
    esac
  else
    case "${anonymous_code:-000}" in
      401|403|404)
        record_pass "http" "unauthenticated GET /metrics not exposed (HTTP $anonymous_code; MA_METRICS_TOKEN not set)"
        ;;
      200)
        record_fail "http" "unauthenticated GET /metrics is readable (HTTP 200) and MA_METRICS_TOKEN is not set"
        ;;
      *)
        record_fail "http" "could not verify /metrics exposure without MA_METRICS_TOKEN (HTTP ${anonymous_code:-000})"
        ;;
    esac
  fi

  local launcher_code
  launcher_code="$(curl -sS --max-time 5 -o /dev/null -w '%{http_code}' "$base_url/internal/launcher/snapshot?limit=1" 2>/dev/null || true)"
  case "${launcher_code:-000}" in
    403|404)
      record_pass "http" "GET /internal/launcher/snapshot rejected at the base URL (HTTP $launcher_code)"
      ;;
    200)
      record_fail "http" "GET /internal/launcher/snapshot returned 200 (internal launcher API is exposed at the base URL)"
      ;;
    401)
      record_fail "http" "GET /internal/launcher/snapshot returned 401 (launcher route is reachable at the base URL; it must not be routed through the public edge)"
      ;;
    *)
      record_fail "http" "could not verify /internal/launcher exposure (HTTP ${launcher_code:-000})"
      ;;
  esac
}

# ---------------------------- Worker probe checks ---------------------------
check_worker_http() {
  if [ "$skip_http" = true ]; then
    record_skip "worker-http" "worker HTTP checks skipped by --skip-http"
    return
  fi
  if [ -z "$worker_probe_url" ]; then
    record_skip "worker-http" "worker probe URL not supplied; pass --worker-probe-url to check /healthz, /readyz, and /metrics"
    return
  fi
  if ! command -v curl >/dev/null 2>&1; then
    record_fail "worker-http" "curl is required for worker probe HTTP checks"
    return
  fi
  local base_url metrics_code body_file="$tmpdir/worker-http.body"
  base_url="$(trim "$worker_probe_url")"
  base_url="${base_url%/}"
  probe_http "worker-http" "$base_url" "$body_file" \
    '^[[:space:]]*ok[[:space:]]*$' \
    '^[[:space:]]*ready[[:space:]]*$' \
    'the worker may be shutting down or unreachable' \
    "worker probe URL" || return 0

  metrics_code="$(curl -sS --max-time 5 -o "$body_file" -w '%{http_code}' "$base_url/metrics" 2>/dev/null || true)"
  if [ "$metrics_code" = "200" ] && grep -Eq '^runtide_worker_up 1$' "$body_file" 2>/dev/null; then
    record_pass "worker-http" "GET /metrics returned 200 (worker probe listener is unauthenticated)"
  else
    record_fail "worker-http" "GET /metrics failed (HTTP ${metrics_code:-000})"
  fi
}

# ------------------------------- Kubernetes topology checks -----------------
check_k8s_topology() {
  if [ "$mode" != "k8s" ]; then
    return 0
  fi
  if [ ! -f "$tmpdir/k8s.facts" ]; then
    record_fail "k8s" "deployment objects were not available for topology checks"
    return
  fi
  local fact
  k8s_fact() { trim "$(cfg_get "$1")"; }

  fact="$(k8s_fact SERVER_REPLICAS)"
  if [[ "$fact" =~ ^[0-9]+$ ]] && [ "$fact" -ge 2 ]; then
    record_pass "k8s" "server replicaCount is $fact (>= 2)"
  else
    record_fail "k8s" "server replicaCount must be >= 2 (got '${fact:-unknown}')"
  fi
  fact="$(k8s_fact SERVER_READY_REPLICAS)"
  if [[ "$fact" =~ ^[0-9]+$ ]] && [ "$fact" -ge 2 ]; then
    record_pass "k8s" "server readyReplicas is $fact"
  else
    record_fail "k8s" "server readyReplicas must be >= 2 (got '${fact:-unknown}')"
  fi
  fact="$(k8s_fact SERVER_STRATEGY_TYPE)"
  if [ "$fact" = "RollingUpdate" ]; then
    record_pass "k8s" "server Deployment uses RollingUpdate"
  else
    record_fail "k8s" "server Deployment strategy must be RollingUpdate (got '${fact:-unset}')"
  fi
  fact="$(k8s_fact SERVER_MAX_UNAVAILABLE)"
  case "$fact" in
    0|0%) record_pass "k8s" "server maxUnavailable=$fact" ;;
    *) record_fail "k8s" "server rollingUpdate.maxUnavailable must be 0 for zero-downtime upgrades (got '${fact:-unset}')" ;;
  esac
  fact="$(k8s_fact SERVER_GRACE)"
  if [[ "$fact" =~ ^[0-9]+$ ]] && [ "$fact" -ge 30 ]; then
    record_pass "k8s" "server terminationGracePeriodSeconds=$fact"
  else
    record_fail "k8s" "server terminationGracePeriodSeconds must be >= 30 (got '${fact:-unknown}')"
  fi
  fact="$(k8s_fact SERVER_HAS_STARTUP_PROBE)"
  if [ "$fact" = "true" ] && [ "$(k8s_fact SERVER_HAS_LIVENESS_PROBE)" = "true" ] && [ "$(k8s_fact SERVER_HAS_READINESS_PROBE)" = "true" ]; then
    record_pass "k8s" "server startup, liveness, and readiness probes are configured"
  else
    record_fail "k8s" "server must configure startup, liveness, and readiness probes"
  fi
  if [ "$(k8s_fact SERVER_POD_RUN_AS_NON_ROOT)" = "true" ] && [ "$(k8s_fact SERVER_CONTAINER_READ_ONLY_ROOTFS)" = "true" ]; then
    record_pass "k8s" "server runs non-root with read-only root filesystem"
  else
    record_fail "k8s" "server pods must run as non-root with a read-only root filesystem"
  fi
  fact="$(k8s_fact SERVER_AUTOMOUNT)"
  if [ "$fact" = "false" ]; then
    record_pass "k8s" "server pods do not automount a ServiceAccount token"
  else
    record_fail "k8s" "server pods must disable automountServiceAccountToken"
  fi
  fact="$(k8s_fact SERVER_IMAGE)"
  if image_is_pinned "$fact"; then
    record_pass "k8s" "server image is pinned"
  else
    record_fail "k8s" "server image must use an explicit tag or digest (got '${fact:-unset}')"
  fi
  fact="$(k8s_fact SERVER_PDB)"
  if [ "$fact" = "true" ]; then
    record_pass "k8s" "server PodDisruptionBudget exists"
  else
    record_fail "k8s" "server PodDisruptionBudget is missing"
  fi
  fact="$(k8s_fact SERVER_ENDPOINTS)"
  if [[ "$fact" =~ ^[0-9]+$ ]] && [ "$fact" -ge 2 ]; then
    record_pass "k8s" "server Service has $fact ready endpoint(s)"
  else
    record_fail "k8s" "server Service must have >= 2 ready endpoints (got '${fact:-unknown}')"
  fi

  fact="$(k8s_fact WORKER_REPLICAS)"
  if [[ "$fact" =~ ^[0-9]+$ ]] && [ "$fact" -ge 2 ]; then
    record_pass "k8s" "worker replicaCount is $fact (>= 2)"
  else
    record_fail "k8s" "worker replicaCount must be >= 2 (got '${fact:-unknown}')"
  fi
  fact="$(k8s_fact WORKER_READY_REPLICAS)"
  if [[ "$fact" =~ ^[0-9]+$ ]] && [ "$fact" -ge 2 ]; then
    record_pass "k8s" "worker readyReplicas is $fact"
  else
    record_fail "k8s" "worker readyReplicas must be >= 2 (got '${fact:-unknown}')"
  fi
  fact="$(k8s_fact WORKER_STRATEGY_TYPE)"
  if [ "$fact" = "RollingUpdate" ]; then
    record_pass "k8s" "worker Deployment uses RollingUpdate"
  else
    record_fail "k8s" "worker Deployment strategy must be RollingUpdate (got '${fact:-unset}')"
  fi
  fact="$(k8s_fact WORKER_MAX_UNAVAILABLE)"
  case "$fact" in
    0|0%) record_pass "k8s" "worker maxUnavailable=$fact" ;;
    *) record_fail "k8s" "worker rollingUpdate.maxUnavailable must be 0 (got '${fact:-unset}')" ;;
  esac
  fact="$(k8s_fact WORKER_AUTOMOUNT)"
  if [ "$fact" = "false" ]; then
    record_pass "k8s" "worker pods do not automount a ServiceAccount token"
  else
    record_fail "k8s" "worker pods must disable automountServiceAccountToken"
  fi
  fact="$(k8s_fact WORKER_GRACE)"
  if [[ "$fact" =~ ^[0-9]+$ ]] && [ "$fact" -ge 60 ]; then
    record_pass "k8s" "worker terminationGracePeriodSeconds=$fact"
  else
    record_fail "k8s" "worker terminationGracePeriodSeconds must be >= 60 for sandbox cleanup (got '${fact:-unknown}')"
  fi
  if [ "$(k8s_fact WORKER_POD_RUN_AS_NON_ROOT)" = "true" ] && [ "$(k8s_fact WORKER_CONTAINER_READ_ONLY_ROOTFS)" = "true" ]; then
    record_pass "k8s" "worker runs non-root with read-only root filesystem"
  else
    record_fail "k8s" "worker pods must run as non-root with a read-only root filesystem"
  fi
  fact="$(k8s_fact WORKER_IMAGE)"
  if image_is_pinned "$fact"; then
    record_pass "k8s" "worker image is pinned"
  else
    record_fail "k8s" "worker image must use an explicit tag or digest (got '${fact:-unset}')"
  fi
  fact="$(k8s_fact WORKER_PDB)"
  if [ "$fact" = "true" ]; then
    record_pass "k8s" "worker PodDisruptionBudget exists"
  else
    record_fail "k8s" "worker PodDisruptionBudget is missing"
  fi
}

check_server_profile
check_worker_profile
check_database
check_http
check_worker_http
check_k8s_topology

report_line "SUMMARY passed=$pass_count failed=$fail_count skipped=$skip_count"
if [ "$fail_count" -eq 0 ]; then
  report_line "RESULT: PASS"
  exit 0
else
  report_line "RESULT: FAIL"
  exit 1
fi
