#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Reproducible local dry-run for the session_events/usage_ledger partition design.

Creates an isolated temporary Postgres database, applies the repository
migrations with psql, builds shadow partitioned tables matching ADR 0041,
backfills deterministic data, verifies schema compatibility, RLS, foreign keys,
query plans, backup/restore, atomic rollback, and a reverse migration, then
drops all temporary resources. The shared/admin database is never modified.

Usage:
  MA_DATABASE_URL=postgres://user@localhost:5432/postgres \
    python3 scripts/partition-dryrun.py [--report FILE] [--keep-temp]
"""

from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MIGRATIONS_DIR = ROOT / "migrations"
DEFAULT_PARTITIONS = 16
SESSION_EVENTS = "session_events"
USAGE_LEDGER = "usage_ledger"
SESSION_EVENTS_PART = "session_events_part"
USAGE_LEDGER_PART = "usage_ledger_part"


class DryRunError(RuntimeError):
    """Raised when a dry-run check fails."""


def utc_now() -> str:
    return _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def redact(text: str) -> str:
    return re.sub(r"postgres(?:ql)?://\S+", "postgres://***", text)


def url_env(url: str, database: str | None = None) -> dict[str, str]:
    parsed = urllib.parse.urlsplit(url)
    env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
    env["PGHOST"] = parsed.hostname or "localhost"
    env["PGPORT"] = str(parsed.port or 5432)
    env["PGUSER"] = urllib.parse.unquote(parsed.username or "")
    password = urllib.parse.unquote(parsed.password or "")
    if password:
        env["PGPASSWORD"] = password
    name = urllib.parse.unquote(parsed.path.lstrip("/").split("/")[0])
    env["PGDATABASE"] = database or (name or "postgres")
    for key, value in urllib.parse.parse_qsl(parsed.query):
        if key.lower() == "sslmode":
            env["PGSSLMODE"] = value
    env["PGOPTIONS"] = "-c client_min_messages=warning"
    env["PGAPPNAME"] = "runtide-partition-dryrun"
    return env


def run_tool(args: list[str], env: dict[str, str], input_text: str | None = None,
             check: bool = True) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        args,
        input=input_text,
        text=True,
        capture_output=True,
        env=env,
        check=False,
    )
    if check and proc.returncode != 0:
        raise DryRunError(
            f"command failed ({proc.returncode}): {' '.join(args[:3])}: "
            f"{redact(proc.stderr.strip() or proc.stdout.strip())}"
        )
    return proc


class Psql:
    """Small psql wrapper bound to one admin URL and a per-call database."""

    def __init__(self, url: str) -> None:
        self.url = url

    def run(self, sql: str, database: str, check: bool = True) -> str:
        sql = "SET client_min_messages TO warning;\n" + sql
        proc = run_tool(
            ["psql", "-X", "-v", "ON_ERROR_STOP=1", "-q", "-A", "-t", "-F", "\t", "-f", "-"],
            url_env(self.url, database),
            input_text=sql,
            check=check,
        )
        return proc.stdout.strip() if check else proc

    def file(self, path: Path, database: str) -> None:
        run_tool(
            ["psql", "-X", "-v", "ON_ERROR_STOP=1", "-q", "-f", str(path)],
            url_env(self.url, database),
        )

    def scalar(self, sql: str, database: str) -> str:
        return self.run(sql, database).strip()

    def json(self, sql: str, database: str):
        raw = self.scalar(sql, database)
        return json.loads(raw) if raw else []

    def expect_error(self, sql: str, database: str, needle: str) -> str:
        proc = run_tool(
            ["psql", "-X", "-v", "ON_ERROR_STOP=1", "-q", "-A", "-t", "-F", "\t", "-f", "-"],
            url_env(self.url, database),
            input_text="SET client_min_messages TO warning;\n" + sql,
            check=False,
        )
        if proc.returncode == 0:
            raise DryRunError(f"expected SQL failure containing {needle!r}")
        stderr = redact(proc.stderr.strip())
        if needle not in stderr:
            raise DryRunError(f"SQL failed for unexpected reason: {stderr}")
        error_lines = [line for line in stderr.splitlines() if "ERROR:" in line]
        return error_lines[0].strip() if error_lines else stderr.splitlines()[-1].strip()


def migrations(psql: Psql, database: str) -> dict:
    files = sorted(MIGRATIONS_DIR.glob("*.sql"))
    if not files:
        raise DryRunError(f"no migrations found in {MIGRATIONS_DIR}")
    started = time.monotonic()
    for path in files:
        psql.file(path, database)
    return {
        "applied": len(files),
        "latest": files[-1].name,
        "duration_ms": round((time.monotonic() - started) * 1000, 1),
    }


def seed_data(psql: Psql, database: str) -> None:
    psql.run(
        """
INSERT INTO workspaces (id, name) VALUES
  ('ws_dryrun_a', 'dryrun workspace a'),
  ('ws_dryrun_b', 'dryrun workspace b');
INSERT INTO agents (id, workspace_id, name, latest_version) VALUES
  ('agent_dryrun_a', 'ws_dryrun_a', 'agent a', 1),
  ('agent_dryrun_b', 'ws_dryrun_b', 'agent b', 1);
INSERT INTO environments (id, workspace_id, name, config) VALUES
  ('env_dryrun_a', 'ws_dryrun_a', 'env a', '{}'::jsonb),
  ('env_dryrun_b', 'ws_dryrun_b', 'env b', '{}'::jsonb);
INSERT INTO sessions (id, workspace_id, environment_id, agent_id, agent_version,
                      agent_snapshot, status)
VALUES
  ('ses_dryrun_a1', 'ws_dryrun_a', 'env_dryrun_a', 'agent_dryrun_a', 1, '{}'::jsonb, 'idle'),
  ('ses_dryrun_a2', 'ws_dryrun_a', 'env_dryrun_a', 'agent_dryrun_a', 1, '{}'::jsonb, 'idle'),
  ('ses_dryrun_b1', 'ws_dryrun_b', 'env_dryrun_b', 'agent_dryrun_b', 1, '{}'::jsonb, 'idle');

INSERT INTO session_events
  (workspace_id, session_id, seq, id, thread_id, type, data, created_at,
   schema_version, provider_event_id)
SELECT 'ws_dryrun_a', 'ses_dryrun_a1', g,
       'ev_a1_' || g,
       CASE WHEN g % 3 = 0 THEN 'thr_a1' ELSE NULL END,
       CASE WHEN g % 2 = 0 THEN 'user.message' ELSE 'agent.message' END,
       jsonb_build_object('n', g),
       timestamptz '2026-12-01 00:00:00+00' + (g || ' minutes')::interval,
       1, CASE WHEN g % 5 = 0 THEN 'prov_a1_' || g ELSE NULL END
FROM generate_series(1, 400) AS g;
INSERT INTO session_events
  (workspace_id, session_id, seq, id, thread_id, type, data, created_at,
   schema_version, provider_event_id)
SELECT 'ws_dryrun_a', 'ses_dryrun_a2', g,
       'ev_a2_' || g,
       CASE WHEN g % 4 = 0 THEN 'thr_a2' ELSE NULL END,
       'agent.thinking', jsonb_build_object('n', g),
       timestamptz '2026-12-02 00:00:00+00' + (g || ' minutes')::interval, 1, NULL
FROM generate_series(1, 250) AS g;
INSERT INTO session_events
  (workspace_id, session_id, seq, id, thread_id, type, data, created_at,
   schema_version, provider_event_id)
SELECT 'ws_dryrun_b', 'ses_dryrun_b1', g,
       'ev_b1_' || g, NULL, 'agent.message', jsonb_build_object('n', g),
       timestamptz '2026-12-03 00:00:00+00' + (g || ' minutes')::interval, 1, NULL
FROM generate_series(1, 150) AS g;

INSERT INTO usage_ledger
  (workspace_id, session_id, attempt_id, provider_id, model, input_tokens,
   output_tokens, cache_read_input_tokens, cache_creation_input_tokens,
   cost_micros, recorded_at)
SELECT CASE WHEN g % 3 = 0 THEN 'ws_dryrun_b' ELSE 'ws_dryrun_a' END,
       CASE WHEN g % 3 = 0 THEN 'ses_dryrun_b1'
            WHEN g % 2 = 0 THEN 'ses_dryrun_a2' ELSE 'ses_dryrun_a1' END,
       'att_dryrun_' || g,
       CASE WHEN g % 2 = 0 THEN 'provider_x' ELSE 'provider_y' END,
       CASE WHEN g % 4 = 0 THEN 'model_big' ELSE 'model_small' END,
       100 + g, 50, 10, 5, 1000 + g * 7,
       now() - (g || ' hours')::interval
FROM generate_series(1, 600) AS g;
-- Simulate consumed/deleted ids so sequence preservation is proven beyond max(id).
SELECT setval('usage_ledger_id_seq', (SELECT MAX(id) FROM usage_ledger) + 37, true);
""",
        database,
    )


def data_digest(psql: Psql, database: str, events_table: str, usage_table: str) -> dict:
    events = psql.scalar(
        f"SELECT count(*) || ':' || md5(coalesce(string_agg(row_to_json(t)::text, E'\\n' "
        f"ORDER BY session_id, seq), '')) FROM (SELECT workspace_id, session_id, seq, id, "
        f"thread_id, type, data, created_at, schema_version, provider_event_id "
        f"FROM {events_table}) t",
        database,
    )
    usage = psql.scalar(
        f"SELECT count(*) || ':' || md5(coalesce(string_agg(row_to_json(t)::text, E'\\n' "
        f"ORDER BY id), '')) FROM (SELECT id, workspace_id, session_id, attempt_id, "
        f"provider_id, model, input_tokens, output_tokens, cache_read_input_tokens, "
        f"cache_creation_input_tokens, cost_micros, recorded_at FROM {usage_table}) t",
        database,
    )
    return {
        "session_events": {"rows": int(events.split(":")[0]), "md5": events.split(":")[1]},
        "usage_ledger": {"rows": int(usage.split(":")[0]), "md5": usage.split(":")[1]},
    }


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def partition_name(table: str, index: int) -> str:
    return f"{table}_p{index}"


def sequence_state(psql: Psql, database: str, sequence: str) -> dict:
    raw = psql.scalar(
        f"SELECT last_value || ':' || is_called FROM {sequence}", database
    )
    last_value, is_called = raw.split(":", 1)
    return {"last_value": int(last_value), "is_called": is_called in ("t", "true")}


def grant_app_acl(psql: Psql, database: str, tables: list[str],
                  sequences: list[str], app_role: str) -> None:
    role = quote_ident(app_role)
    for table in tables:
        psql.run(
            f"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE {table} TO {role};",
            database,
        )
    for sequence in sequences:
        psql.run(
            f"GRANT USAGE, SELECT ON SEQUENCE {sequence} TO {role};",
            database,
        )


def capture_acl(psql: Psql, database: str, relations: list[str]) -> dict:
    names = ",".join(quote_literal(name) for name in relations)
    rows = psql.json(
        "SELECT json_agg(row_to_json(t)) FROM (SELECT c.relname, "
        "coalesce(array_to_string(c.relacl, '|'), '') AS acl "
        "FROM pg_class c WHERE c.relnamespace = 'public'::regnamespace "
        f"AND c.relname IN ({names}) ORDER BY c.relname) t",
        database,
    )
    return {row["relname"]: row["acl"] for row in rows}


def cleanup_temp_resources(psql: Psql, admin_db: str, database: str,
                           app_role: str) -> dict:
    psql.run(
        f"DROP DATABASE IF EXISTS {quote_ident(database)} WITH (FORCE);",
        admin_db,
        check=False,
    )
    psql.run(
        f"DROP ROLE IF EXISTS {quote_ident(app_role)};",
        admin_db,
        check=False,
    )
    database_absent = psql.scalar(
        "SELECT count(*)::int FROM pg_database WHERE datname = "
        f"{quote_literal(database)}",
        admin_db,
    ) == "0"
    role_absent = psql.scalar(
        "SELECT count(*)::int FROM pg_roles WHERE rolname = "
        f"{quote_literal(app_role)}",
        admin_db,
    ) == "0"
    return {
        "database_absent": database_absent,
        "role_absent": role_absent,
        "temporary_resources_dropped": database_absent and role_absent,
    }


def create_shadow_sql(psql: Psql, database: str, partitions: int) -> None:
    def hash_partitions(parent: str) -> str:
        stmts = []
        for i in range(partitions):
            name = partition_name(parent, i)
            stmts.append(
                f"CREATE TABLE {name} PARTITION OF {parent} "
                f"FOR VALUES WITH (MODULUS {partitions}, REMAINDER {i});"
            )
            stmts.append(f"ALTER TABLE {name} ENABLE ROW LEVEL SECURITY;")
            stmts.append(f"ALTER TABLE {name} FORCE ROW LEVEL SECURITY;")
            stmts.append(
                f"CREATE POLICY {name}_workspace_isolation ON {name} "
                "USING (workspace_id = current_setting('app.workspace_id', true)) "
                "WITH CHECK (workspace_id = current_setting('app.workspace_id', true));"
            )
        return "\n".join(stmts)

    def table_policy(table: str) -> str:
        return f"""
ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;
ALTER TABLE {table} FORCE ROW LEVEL SECURITY;
CREATE POLICY {table}_workspace_isolation ON {table}
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));
"""

    psql.run(
        f"""
CREATE TABLE {SESSION_EVENTS_PART} (
    workspace_id text NOT NULL,
    session_id text NOT NULL,
    seq bigint NOT NULL,
    id text NOT NULL,
    thread_id text,
    type text NOT NULL,
    data jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    schema_version smallint NOT NULL DEFAULT 1,
    provider_event_id text,
    primary_visible boolean NOT NULL DEFAULT true,
    PRIMARY KEY (session_id, seq),
    UNIQUE (session_id, id)
) PARTITION BY HASH (session_id);
{hash_partitions(SESSION_EVENTS_PART)}
{table_policy(SESSION_EVENTS_PART)}
CREATE INDEX {SESSION_EVENTS_PART}_type_idx
    ON {SESSION_EVENTS_PART} (session_id, type, seq);
CREATE INDEX {SESSION_EVENTS_PART}_workspace_session_seq_idx
    ON {SESSION_EVENTS_PART} (workspace_id, session_id, seq);
CREATE INDEX {SESSION_EVENTS_PART}_workspace_session_thread_seq_idx
    ON {SESSION_EVENTS_PART} (workspace_id, session_id, thread_id, seq);
CREATE INDEX {SESSION_EVENTS_PART}_primary_visible_idx
    ON {SESSION_EVENTS_PART} (workspace_id, session_id, seq)
    WHERE primary_visible;
CREATE INDEX {SESSION_EVENTS_PART}_allow_confirmation_idx
    ON {SESSION_EVENTS_PART} (workspace_id, session_id, (data->>'tool_use_id'))
    WHERE type = 'user.tool_confirmation' AND data->>'result' = 'allow';
ALTER TABLE {SESSION_EVENTS_PART}
    ADD CONSTRAINT {SESSION_EVENTS_PART}_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id) ON DELETE CASCADE;
ALTER TABLE {SESSION_EVENTS_PART}
    ADD CONSTRAINT {SESSION_EVENTS_PART}_workspace_session_fk
    FOREIGN KEY (workspace_id, session_id) REFERENCES sessions (workspace_id, id)
    ON DELETE CASCADE;

CREATE TABLE {USAGE_LEDGER_PART} (
    id bigserial,
    workspace_id text NOT NULL,
    session_id text NOT NULL,
    attempt_id text NOT NULL,
    provider_id text NOT NULL,
    model text NOT NULL,
    input_tokens bigint NOT NULL DEFAULT 0,
    output_tokens bigint NOT NULL DEFAULT 0,
    cache_read_input_tokens bigint NOT NULL DEFAULT 0,
    cache_creation_input_tokens bigint NOT NULL DEFAULT 0,
    cost_micros bigint NOT NULL DEFAULT 0,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id, workspace_id),
    UNIQUE (workspace_id, attempt_id)
) PARTITION BY HASH (workspace_id);
{hash_partitions(USAGE_LEDGER_PART)}
{table_policy(USAGE_LEDGER_PART)}
CREATE INDEX {USAGE_LEDGER_PART}_workspace_recorded_idx
    ON {USAGE_LEDGER_PART} (workspace_id, recorded_at DESC, id DESC);
CREATE INDEX {USAGE_LEDGER_PART}_workspace_session_idx
    ON {USAGE_LEDGER_PART} (workspace_id, session_id, recorded_at DESC, id DESC);
CREATE INDEX {USAGE_LEDGER_PART}_workspace_model_idx
    ON {USAGE_LEDGER_PART} (workspace_id, provider_id, model, recorded_at DESC);
ALTER TABLE {USAGE_LEDGER_PART}
    ADD CONSTRAINT {USAGE_LEDGER_PART}_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id) ON DELETE CASCADE;
""",
        database,
    )


def backfill(psql: Psql, database: str) -> dict:
    started = time.monotonic()
    source_seq = sequence_state(psql, database, "usage_ledger_id_seq")
    psql.run(
        f"""
INSERT INTO {SESSION_EVENTS_PART}
    (workspace_id, session_id, seq, id, thread_id, type, data, created_at,
     schema_version, provider_event_id, primary_visible)
SELECT workspace_id, session_id, seq, id, thread_id, type, data, created_at,
       schema_version, provider_event_id, primary_visible
FROM {SESSION_EVENTS};
INSERT INTO {USAGE_LEDGER_PART}
    (id, workspace_id, session_id, attempt_id, provider_id, model, input_tokens,
     output_tokens, cache_read_input_tokens, cache_creation_input_tokens,
     cost_micros, recorded_at)
SELECT id, workspace_id, session_id, attempt_id, provider_id, model, input_tokens,
       output_tokens, cache_read_input_tokens, cache_creation_input_tokens,
       cost_micros, recorded_at
FROM {USAGE_LEDGER};
SELECT setval('{USAGE_LEDGER_PART}_id_seq',
              GREATEST({source_seq["last_value"]},
                       (SELECT COALESCE(MAX(id), 1) FROM {USAGE_LEDGER_PART})), true);
""",
        database,
    )
    shadow_seq = sequence_state(psql, database, f"{USAGE_LEDGER_PART}_id_seq")
    expected_last = max(source_seq["last_value"], 1)
    max_id = int(psql.scalar(f"SELECT COALESCE(MAX(id), 0) FROM {USAGE_LEDGER_PART}", database))
    expected_last = max(expected_last, max_id)
    if shadow_seq != {"last_value": expected_last, "is_called": True}:
        raise DryRunError(
            f"shadow sequence state {shadow_seq} does not preserve source {source_seq}"
        )
    return {
        "duration_ms": round((time.monotonic() - started) * 1000, 1),
        "source_sequence_last_value": source_seq["last_value"],
        "source_sequence_is_called": source_seq["is_called"],
        "shadow_sequence_last_value": shadow_seq["last_value"],
        "shadow_sequence_is_called": shadow_seq["is_called"],
    }


def catalog(psql: Psql, database: str, tables: list[str]) -> dict:
    names = ",".join(f"'{t}'" for t in tables)
    cols = psql.json(
        "SELECT json_agg(row_to_json(t)) FROM (SELECT table_name, ordinal_position, "
        "column_name, data_type, udt_name, is_nullable, column_default "
        f"FROM information_schema.columns WHERE table_schema = 'public' AND table_name IN ({names}) "
        "ORDER BY table_name, ordinal_position) t",
        database,
    )
    cons = psql.json(
        "SELECT json_agg(row_to_json(t)) FROM (SELECT conrelid::regclass::text AS table_name, "
        "conname, contype, convalidated, pg_get_constraintdef(oid) AS def "
        "FROM pg_constraint WHERE connamespace = 'public'::regnamespace "
        f"AND conrelid::regclass::text IN ({names}) ORDER BY 1, 2) t",
        database,
    )
    idx = psql.json(
        "SELECT json_agg(row_to_json(t)) FROM (SELECT tablename, indexname, indexdef "
        f"FROM pg_indexes WHERE schemaname = 'public' AND tablename IN ({names}) "
        "ORDER BY tablename, indexname) t",
        database,
    )
    rls = psql.json(
        "SELECT json_agg(row_to_json(t)) FROM (SELECT c.relname, c.relkind::text AS relkind, "
        "c.relrowsecurity, c.relforcerowsecurity, "
        "(SELECT count(*) FROM pg_policies p WHERE p.schemaname = 'public' "
        "AND p.tablename = c.relname)::int AS policies "
        "FROM pg_class c WHERE c.relnamespace = 'public'::regnamespace "
        f"AND c.relname IN ({names}) ORDER BY c.relname) t",
        database,
    )
    policies = psql.json(
        "SELECT json_agg(row_to_json(t)) FROM (SELECT tablename, policyname, cmd, qual, with_check "
        f"FROM pg_policies WHERE schemaname = 'public' AND tablename IN ({names}) "
        "ORDER BY tablename, policyname) t",
        database,
    )
    return {"columns": cols, "constraints": cons, "indexes": idx, "rls": rls,
            "policies": policies}


def normalize_default(value: str | None) -> str | None:
    if value is None:
        return None
    return re.sub(r"nextval\('(?:public\.)?[^']*_id_seq'::regclass\)", "nextval(<id_seq>)", value)


def normalize_def(value: str) -> str:
    return re.sub(r" NOT VALID$", "", value)


def normalize_index(indexdef: str) -> str:
    match = re.match(r"^CREATE (UNIQUE )?INDEX \S+ ON (?:ONLY )?public\.\S+ (.*)$", indexdef)
    if not match:
        return indexdef
    return f"{match.group(1) or ''}{match.group(2)}"


def column_signature(entry: dict) -> tuple:
    return (
        entry["column_name"],
        entry["data_type"],
        entry["udt_name"],
        entry["is_nullable"],
        normalize_default(entry["column_default"]),
    )


def source_fk_preflight(psql: Psql, database: str) -> dict:
    violations = psql.json(
        "SELECT json_agg(row_to_json(t)) FROM ("
        "SELECT 'session_events_missing_workspace' AS check, count(*)::int AS violations "
        "FROM session_events e LEFT JOIN workspaces w ON w.id = e.workspace_id "
        "WHERE w.id IS NULL "
        "UNION ALL "
        "SELECT 'session_events_missing_session', count(*)::int "
        "FROM session_events e LEFT JOIN sessions s "
        "ON s.workspace_id = e.workspace_id AND s.id = e.session_id WHERE s.id IS NULL "
        "UNION ALL "
        "SELECT 'usage_ledger_missing_workspace', count(*)::int "
        "FROM usage_ledger u LEFT JOIN workspaces w ON w.id = u.workspace_id "
        "WHERE w.id IS NULL) t",
        database,
    )
    return {
        "checks": violations,
        "total_violations": sum(row["violations"] for row in violations),
        "note": (
            "Partitioned tables cannot add NOT VALID foreign keys in PostgreSQL 17, "
            "so the shadow FKs are validated at creation. Production cutover must run "
            "this preflight against legacy NOT VALID source rows before backfill."
        ),
    }


def check_schema_compatibility(psql: Psql, database: str, source: dict, partitions: int) -> dict:
    proto = catalog(psql, database, [SESSION_EVENTS_PART, USAGE_LEDGER_PART])
    def cols(table: str, cat: dict) -> list[tuple]:
        return [column_signature(e) for e in cat["columns"] if e["table_name"] == table]

    def constraints(table: str, cat: dict) -> list[tuple]:
        return sorted(
            (e["contype"], normalize_def(e["def"]))
            for e in cat["constraints"]
            if e["table_name"] == table
        )

    def indexes(table: str, cat: dict) -> set[str]:
        return {
            normalize_index(e["indexdef"])
            for e in cat["indexes"]
            if e["tablename"] == table
        }

    columns_match = (
        cols(SESSION_EVENTS, source) == cols(SESSION_EVENTS_PART, proto)
        and cols(USAGE_LEDGER, source) == cols(USAGE_LEDGER_PART, proto)
    )
    if not columns_match:
        raise DryRunError("partitioned shadow columns/defaults do not match source tables")

    session_event_constraints_match = constraints(
        SESSION_EVENTS, source
    ) == constraints(SESSION_EVENTS_PART, proto)
    if not session_event_constraints_match:
        raise DryRunError("session_events constraints do not match partitioned shadow")

    session_event_indexes_match = indexes(
        SESSION_EVENTS, source
    ) == indexes(SESSION_EVENTS_PART, proto)
    if not session_event_indexes_match:
        raise DryRunError("session_events indexes do not match partitioned shadow")

    def secondary(table: str, cat: dict) -> set[str]:
        return {
            definition for definition in indexes(table, cat)
            if not definition.startswith("UNIQUE ")
        }

    usage_secondary_match = secondary(USAGE_LEDGER, source) == secondary(
        USAGE_LEDGER_PART, proto
    )
    if not usage_secondary_match:
        raise DryRunError("usage_ledger secondary indexes do not match partitioned shadow")

    usage_fk_source = sorted(
        normalize_def(e["def"]) for e in source["constraints"]
        if e["table_name"] == USAGE_LEDGER and e["contype"] == "f"
    )
    usage_fk_proto = sorted(
        normalize_def(e["def"]) for e in proto["constraints"]
        if e["table_name"] == USAGE_LEDGER_PART and e["contype"] == "f"
    )
    if usage_fk_source != usage_fk_proto:
        raise DryRunError("usage_ledger foreign key does not match partitioned shadow")

    rls_checks = {}
    for table, parent in (
        (SESSION_EVENTS_PART, SESSION_EVENTS_PART),
        (USAGE_LEDGER_PART, USAGE_LEDGER_PART),
    ):
        names = [parent] + [partition_name(table, i) for i in range(partitions)]
        cat = catalog(psql, database, names)
        for entry in cat["rls"]:
            if not (entry["relrowsecurity"] and entry["relforcerowsecurity"]):
                raise DryRunError(f"RLS not enabled+forced on {entry['relname']}")
            if entry["policies"] < 1:
                raise DryRunError(f"RLS policy missing on {entry['relname']}")
        rls_checks[table] = {
            "relations": len(cat["rls"]),
            "all_enabled_and_forced": True,
            "all_have_policy": True,
        }

    source_fk_not_valid = [
        e["conname"] for e in source["constraints"]
        if e["table_name"] == SESSION_EVENTS and e["contype"] == "f" and not e["convalidated"]
    ]
    proto_fk_validated = all(
        e["convalidated"] for e in proto["constraints"]
        if e["table_name"] == SESSION_EVENTS_PART and e["contype"] == "f"
    )

    return {
        "columns_match": columns_match,
        "column_defaults_normalized": "usage_ledger.id sequence name only",
        "session_events_constraints_match": session_event_constraints_match,
        "session_events_indexes_match": session_event_indexes_match,
        "usage_ledger_secondary_indexes_match": usage_secondary_match,
        "usage_ledger_foreign_key_matches": True,
        "usage_ledger_constraint_deltas": [
            "PRIMARY KEY (id) -> PRIMARY KEY (id, workspace_id)",
            "UNIQUE (attempt_id) -> UNIQUE (workspace_id, attempt_id)",
            "ON CONFLICT (attempt_id) -> ON CONFLICT (workspace_id, attempt_id)",
        ],
        "foreign_key_validation": {
            "source_not_valid": source_fk_not_valid,
            "partitioned_validated_after_backfill": proto_fk_validated,
        },
        "rls": rls_checks,
        "partitioned_tables": {
            "session_events": {
                "partitions": partitions,
                "key": psql.scalar(
                    f"SELECT pg_get_partkeydef('{SESSION_EVENTS_PART}'::regclass)", database),
                "bound_count": int(psql.scalar(
                    f"SELECT count(*) FROM pg_inherits "
                    f"WHERE inhparent = '{SESSION_EVENTS_PART}'::regclass", database)),
            },
            "usage_ledger": {
                "partitions": partitions,
                "key": psql.scalar(
                    f"SELECT pg_get_partkeydef('{USAGE_LEDGER_PART}'::regclass)", database),
                "bound_count": int(psql.scalar(
                    f"SELECT count(*) FROM pg_inherits "
                    f"WHERE inhparent = '{USAGE_LEDGER_PART}'::regclass", database)),
            },
        },
    }


def rls_checks(psql: Psql, database: str, app_role: str, partitions: int) -> dict:
    role = quote_ident(app_role)
    source_a_partition = psql.scalar(
        f"SELECT tableoid::regclass::text FROM {SESSION_EVENTS_PART} "
        "WHERE session_id = 'ses_dryrun_a1' LIMIT 1",
        database,
    )
    if not source_a_partition:
        raise DryRunError("failed to locate session_events partition for ws_dryrun_a")
    usage_a_partition = psql.scalar(
        f"SELECT tableoid::regclass::text FROM {USAGE_LEDGER_PART} "
        "WHERE workspace_id = 'ws_dryrun_a' LIMIT 1",
        database,
    )
    scoped = psql.run(
        f"""
SET ROLE {role};
SET app.workspace_id = 'ws_dryrun_a';
SELECT 'events_ws_a=' || count(*) FROM {SESSION_EVENTS_PART};
SELECT 'events_ws_b_visible=' || count(*) FROM {SESSION_EVENTS_PART}
 WHERE workspace_id = 'ws_dryrun_b';
SELECT 'usage_ws_a=' || count(*) FROM {USAGE_LEDGER_PART};
RESET app.workspace_id;
SELECT 'events_no_context=' || count(*) FROM {SESSION_EVENTS_PART};
SELECT 'usage_no_context=' || count(*) FROM {USAGE_LEDGER_PART};
SET app.workspace_id = 'ws_dryrun_b';
SELECT 'events_ws_b_other_visible=' || count(*) FROM {SESSION_EVENTS_PART}
 WHERE session_id = 'ses_dryrun_a1';
""",
        database,
    )
    values = dict(line.split("=", 1) for line in scoped.splitlines() if "=" in line)
    if values != {
        "events_ws_a": "650",
        "events_ws_b_visible": "0",
        "usage_ws_a": "400",
        "events_no_context": "0",
        "usage_no_context": "0",
        "events_ws_b_other_visible": "0",
    }:
        raise DryRunError(f"RLS scoped visibility mismatch: {values}")
    if int(values["events_no_context"]) != 0 or int(values["usage_no_context"]) != 0:
        raise DryRunError("unset workspace context must match no rows")
    if int(values["events_ws_b_other_visible"]) != 0:
        raise DryRunError("workspace B must not see workspace A events")

    direct = psql.run(
        f"""
SET ROLE {role};
SET app.workspace_id = 'ws_dryrun_a';
SELECT 'direct_partition_ws_a=' || count(*) FROM {source_a_partition}
 WHERE workspace_id = 'ws_dryrun_a';
SELECT 'direct_usage_partition_ws_a=' || count(*) FROM {usage_a_partition}
 WHERE workspace_id = 'ws_dryrun_a';
RESET app.workspace_id;
SELECT 'direct_partition_no_context=' || count(*) FROM {source_a_partition};
SELECT 'direct_usage_partition_no_context=' || count(*) FROM {usage_a_partition};
SET app.workspace_id = 'ws_dryrun_b';
SELECT 'direct_partition_cross_ws=' || count(*) FROM {source_a_partition}
 WHERE workspace_id = 'ws_dryrun_a';
SELECT 'direct_usage_partition_cross_ws=' || count(*) FROM {usage_a_partition}
 WHERE workspace_id = 'ws_dryrun_a';
""",
        database,
    )
    direct_values = dict(line.split("=", 1) for line in direct.splitlines() if "=" in line)
    if int(direct_values["direct_partition_ws_a"]) == 0 or int(
        direct_values["direct_usage_partition_ws_a"]
    ) == 0:
        raise DryRunError(f"direct partition scoped reads failed: {direct_values}")
    for key in (
        "direct_partition_no_context",
        "direct_usage_partition_no_context",
        "direct_partition_cross_ws",
        "direct_usage_partition_cross_ws",
    ):
        if int(direct_values[key]) != 0:
            raise DryRunError(f"direct partition RLS hole: {key}={direct_values[key]}")

    cross_error = psql.expect_error(
        f"""
SET ROLE {role};
SET app.workspace_id = 'ws_dryrun_b';
INSERT INTO {USAGE_LEDGER_PART}
  (workspace_id, session_id, attempt_id, provider_id, model)
VALUES ('ws_dryrun_a', 'ses_dryrun_a1', 'att_cross_ws', 'p', 'm');
""",
        database,
        "row-level security policy",
    )
    return {
        "parent_scoped_visibility": True,
        "unset_context_returns_empty": True,
        "cross_workspace_read_hidden": True,
        "direct_partition_scoped": True,
        "direct_partition_no_context_empty": True,
        "direct_partition_cross_workspace_empty": True,
        "cross_workspace_write_rejected": True,
        "cross_workspace_write_error": cross_error,
    }


def fk_and_conflict_checks(psql: Psql, database: str) -> dict:
    cascade = psql.scalar(
        f"""
BEGIN;
INSERT INTO workspaces (id, name) VALUES ('ws_cascade', 'cascade');
INSERT INTO agents (id, workspace_id, name, latest_version)
VALUES ('agent_cascade', 'ws_cascade', 'a', 1);
INSERT INTO environments (id, workspace_id, name, config)
VALUES ('env_cascade', 'ws_cascade', 'e', '{{}}'::jsonb);
INSERT INTO sessions (id, workspace_id, environment_id, agent_id, agent_version,
                      agent_snapshot, status)
VALUES ('ses_cascade', 'ws_cascade', 'env_cascade', 'agent_cascade', 1,
        '{{}}'::jsonb, 'idle');
INSERT INTO {SESSION_EVENTS_PART}
  (workspace_id, session_id, seq, id, type, data)
VALUES ('ws_cascade', 'ses_cascade', 1, 'ev_cascade', 'x', '{{}}'::jsonb);
INSERT INTO {USAGE_LEDGER_PART}
  (workspace_id, session_id, attempt_id, provider_id, model)
VALUES ('ws_cascade', 'ses_cascade', 'att_cascade', 'p', 'm');
DELETE FROM sessions WHERE id = 'ses_cascade';
SELECT 'session_delete_events=' || count(*) FROM {SESSION_EVENTS_PART}
 WHERE session_id = 'ses_cascade';
SELECT 'session_delete_usage=' || count(*) FROM {USAGE_LEDGER_PART}
 WHERE session_id = 'ses_cascade';
DELETE FROM workspaces WHERE id = 'ws_cascade';
SELECT 'workspace_delete_usage=' || count(*) FROM {USAGE_LEDGER_PART}
 WHERE workspace_id = 'ws_cascade';
ROLLBACK;
""",
        database,
    )
    cascade_values = dict(line.split("=", 1) for line in cascade.splitlines() if "=" in line)
    if cascade_values != {
        "session_delete_events": "0",
        "session_delete_usage": "1",
        "workspace_delete_usage": "0",
    }:
        raise DryRunError(f"unexpected FK cascade behavior: {cascade_values}")

    cross_fk_error = psql.expect_error(
        f"""
INSERT INTO {SESSION_EVENTS_PART}
  (workspace_id, session_id, seq, id, type, data)
VALUES ('ws_dryrun_b', 'ses_dryrun_a1', 9999, 'ev_cross_fk', 'x', '{{}}'::jsonb);
""",
        database,
        "foreign key constraint",
    )

    legacy_conflict = psql.expect_error(
        f"""
INSERT INTO {USAGE_LEDGER_PART}
  (workspace_id, session_id, attempt_id, provider_id, model)
VALUES ('ws_dryrun_a', 'ses_dryrun_a1', 'att_legacy_conflict', 'p', 'm')
ON CONFLICT (attempt_id) DO NOTHING;
""",
        database,
        "no unique or exclusion constraint matching the ON CONFLICT specification",
    )
    insert_sql = f"""
INSERT INTO {USAGE_LEDGER_PART}
  (workspace_id, session_id, attempt_id, provider_id, model)
VALUES ('ws_dryrun_a', 'ses_dryrun_a1', 'att_new_conflict', 'p', 'm')
ON CONFLICT (workspace_id, attempt_id) DO NOTHING;
"""
    psql.run(insert_sql, database)
    duplicate = psql.run(insert_sql, database)
    if duplicate != "":
        raise DryRunError("duplicate attempt insert should be a no-op")
    rows = psql.scalar(
        f"SELECT count(*) FROM {USAGE_LEDGER_PART} "
        "WHERE workspace_id = 'ws_dryrun_a' AND attempt_id = 'att_new_conflict'",
        database,
    )
    if rows != "1":
        raise DryRunError(f"expected one conflict row, got {rows}")
    psql.run(
        f"DELETE FROM {USAGE_LEDGER_PART} "
        "WHERE workspace_id = 'ws_dryrun_a' AND attempt_id = 'att_new_conflict';",
        database,
    )

    return {
        "session_delete_cascades_events": True,
        "workspace_delete_cascades_usage": True,
        "cross_workspace_session_reference_rejected": True,
        "cross_workspace_session_error": cross_fk_error,
        "legacy_on_conflict_attempt_id_rejected": True,
        "legacy_on_conflict_error": legacy_conflict,
        "workspace_attempt_conflict_supported": True,
        "duplicate_attempt_noop_verified": True,
    }


def explain_checks(psql: Psql, database: str, app_role: str,
                   events_table: str, usage_table: str, partitions: int) -> dict:
    role = quote_ident(app_role)
    statements = {
        "session_events_replay_generic": f"""
SET ROLE {role};
SET app.workspace_id = 'ws_dryrun_a';
SET plan_cache_mode = force_generic_plan;
PREPARE replay(text, text, bigint) AS
  SELECT id, seq, type, data FROM {events_table}
  WHERE workspace_id = $1 AND session_id = $2 AND seq > $3
  ORDER BY seq ASC LIMIT 50;
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) EXECUTE replay('ws_dryrun_a', 'ses_dryrun_a1', 100);
RESET plan_cache_mode;
""",
        "session_events_thread_replay_generic": f"""
SET ROLE {role};
SET app.workspace_id = 'ws_dryrun_a';
SET plan_cache_mode = force_generic_plan;
PREPARE thread_replay(text, text, text, bigint) AS
  SELECT id, seq FROM {events_table}
  WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 AND seq > $4
  ORDER BY seq ASC LIMIT 50;
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
  EXECUTE thread_replay('ws_dryrun_a', 'ses_dryrun_a1', 'thr_a1', 10);
RESET plan_cache_mode;
""",
        "session_events_max_seq": f"""
SET ROLE {role};
SET app.workspace_id = 'ws_dryrun_a';
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
  SELECT COALESCE(MAX(seq), 0) FROM {events_table}
  WHERE workspace_id = 'ws_dryrun_a' AND session_id = 'ses_dryrun_a2';
""",
        "session_events_retention_delete": f"""
SET ROLE {role};
SET app.workspace_id = 'ws_dryrun_a';
EXPLAIN (COSTS OFF)
  DELETE FROM {events_table}
  WHERE workspace_id = 'ws_dryrun_a' AND session_id = 'ses_dryrun_a1';
""",
        "usage_workspace_window_generic": f"""
SET ROLE {role};
SET app.workspace_id = 'ws_dryrun_a';
SET plan_cache_mode = force_generic_plan;
PREPARE usage_window(text, timestamptz) AS
  SELECT count(*), coalesce(sum(input_tokens), 0)
  FROM {usage_table}
  WHERE workspace_id = $1 AND recorded_at >= $2;
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
  EXECUTE usage_window('ws_dryrun_a', now() - interval '10 days');
RESET plan_cache_mode;
""",
        "usage_monthly_budget_generic": f"""
SET ROLE {role};
SET app.workspace_id = 'ws_dryrun_a';
SET plan_cache_mode = force_generic_plan;
PREPARE usage_budget(text, timestamptz) AS
  SELECT coalesce(sum(input_tokens + output_tokens + cache_read_input_tokens
                      + cache_creation_input_tokens), 0)
  FROM {usage_table}
  WHERE workspace_id = $1 AND recorded_at >= $2;
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
  EXECUTE usage_budget('ws_dryrun_a',
    date_trunc('month', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC');
RESET plan_cache_mode;
""",
        "usage_workspace_report": f"""
SET ROLE {role};
SET app.workspace_id = 'ws_dryrun_a';
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
  SELECT provider_id, model, count(*), coalesce(sum(cost_micros), 0)
  FROM {usage_table}
  WHERE workspace_id = 'ws_dryrun_a'
    AND recorded_at >= now() - interval '30 days'
    AND recorded_at < now() + interval '1 day'
  GROUP BY provider_id, model
  ORDER BY 4 DESC, 1 ASC, 2 ASC;
""",
        "usage_retention_delete": f"""
SET ROLE {role};
SET app.workspace_id = 'ws_dryrun_a';
EXPLAIN (COSTS OFF)
  DELETE FROM {usage_table} WHERE workspace_id = 'ws_dryrun_a';
""",
    }
    expected_partitions = partitions
    plans = {}
    for name, sql in statements.items():
        text = psql.run(sql, database)
        lines = [line.rstrip() for line in text.splitlines() if line.strip()]
        subplans_removed = 0
        for line in lines:
            match = re.search(r"Subplans Removed:\s*(\d+)", line)
            if match:
                subplans_removed += int(match.group(1))
        planning = _extract_ms(lines, "Planning Time:")
        execution = _extract_ms(lines, "Execution Time:")
        generic = "PREPARE" in sql
        plans[name] = {
            "plan": lines,
            "planning_ms": planning,
            "execution_ms": execution,
            "generic_plan": generic,
            "subplans_removed": subplans_removed,
        }
        if "retention_delete" in name:
            continue
        if generic:
            if subplans_removed != expected_partitions - 1:
                raise DryRunError(
                    f"{name}: expected {expected_partitions - 1} pruned subplans, "
                    f"got {subplans_removed}\n" + "\n".join(lines)
                )
        else:
            referenced = {
                part
                for part in [
                    f"{parent}_p{i}"
                    for parent in (events_table, usage_table)
                    for i in range(expected_partitions)
                ]
                if any(re.search(rf"(?<![A-Za-z0-9_]){re.escape(part)}(?![A-Za-z0-9_])", line)
                       for line in lines)
            }
            if len(referenced) != 1:
                raise DryRunError(
                    f"{name}: expected exactly one partition reference, got "
                    f"{sorted(referenced)}\n" + "\n".join(lines)
                )
    return plans


def _extract_ms(lines: list[str], label: str) -> float | None:
    for line in lines:
        if line.strip().startswith(label):
            match = re.search(r"([0-9.]+)\s*ms", line)
            if match:
                return float(match.group(1))
    return None


def maintenance_checks(psql: Psql, database: str, partitions: int) -> dict:
    bounds = psql.json(
        "SELECT json_agg(row_to_json(t)) FROM (SELECT c.relname, "
        "pg_get_expr(c.relpartbound, c.oid) AS bound "
        f"FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
        f"WHERE i.inhparent IN ('{SESSION_EVENTS_PART}'::regclass, "
        f"'{USAGE_LEDGER_PART}'::regclass) ORDER BY 1) t",
        database,
    )
    default_parts = [b for b in bounds if b["bound"] == "DEFAULT"]
    if default_parts:
        raise DryRunError("hash partitions must not include a DEFAULT partition")
    if len(bounds) != partitions * 2:
        raise DryRunError(f"expected {partitions * 2} child partitions, got {len(bounds)}")
    overlap_error = psql.expect_error(
        f"CREATE TABLE {SESSION_EVENTS_PART}_overlap "
        f"PARTITION OF {SESSION_EVENTS_PART} "
        f"FOR VALUES WITH (MODULUS {partitions * 2}, REMAINDER 0);",
        database,
        "would overlap",
    )
    return {
        "child_partitions": len(bounds),
        "no_default_partition": True,
        "hash_modulus_fixed": True,
        "overlapping_partition_rejected": True,
        "overlap_error": overlap_error,
        "bounds_sample": bounds[:2] + bounds[partitions:partitions + 2],
        "maintenance_note": (
            "Hash modulus is fixed by the partition bounds; routine maintenance is "
            "autovacuum/analyze/reindex per partition, and changing the count requires "
            "the same shadow-table rebuild and cutover procedure."
        ),
    }


def backup_restore_check(psql: Psql, admin_url: str, database: str,
                         restore_db: str, admin_db: str, expected_acl: dict) -> dict:
    with tempfile.TemporaryDirectory(prefix="runtide-partition-dryrun-") as work:
        dump_path = Path(work) / "pre-cutover.dump"
        run_tool(
            ["pg_dump", "--format=custom", "--no-owner", "--file", str(dump_path)],
            url_env(admin_url, database),
        )
        digest = hashlib.sha256(dump_path.read_bytes()).hexdigest()
        size = dump_path.stat().st_size
        created = False
        try:
            psql.run(
                f"CREATE DATABASE {quote_ident(restore_db)};",
                admin_db,
            )
            created = True
            run_tool(
                ["pg_restore", "--no-owner", "--exit-on-error",
                 "--dbname", restore_db, str(dump_path)],
                url_env(admin_url, restore_db),
            )
            source_digest = data_digest(psql, database, SESSION_EVENTS, USAGE_LEDGER)
            restored_digest = data_digest(psql, restore_db, SESSION_EVENTS, USAGE_LEDGER)
            if source_digest != restored_digest:
                raise DryRunError("restored backup data digest mismatch")
            rls = psql.json(
                "SELECT json_agg(row_to_json(t)) FROM (SELECT relname, relrowsecurity, "
                "relforcerowsecurity FROM pg_class WHERE relnamespace = 'public'::regnamespace "
                "AND relname IN ('session_events', 'usage_ledger') ORDER BY relname) t",
                restore_db,
            )
            if len(rls) != 2 or not all(r["relrowsecurity"] and r["relforcerowsecurity"] for r in rls):
                raise DryRunError("restored backup lost RLS flags")
            restored_acl = capture_acl(
                psql, restore_db,
                [SESSION_EVENTS, USAGE_LEDGER, "usage_ledger_id_seq"],
            )
            if (restored_acl[SESSION_EVENTS] != expected_acl["table_acl"]
                    or restored_acl[USAGE_LEDGER] != expected_acl["table_acl"]
                    or restored_acl["usage_ledger_id_seq"] != expected_acl["sequence_acl"]):
                raise DryRunError(f"restored backup ACL mismatch: {restored_acl}")
            return {
                "dump_sha256": digest,
                "dump_bytes": size,
                "restore_verified": True,
                "restored_row_digest_matches": True,
                "restored_rls_preserved": True,
                "restored_acl_preserved": True,
            }
        finally:
            if created:
                psql.run(
                    f"DROP DATABASE IF EXISTS {quote_ident(restore_db)} WITH (FORCE);",
                    admin_db,
                    check=False,
                )


def cutover_statements(partitions: int) -> list[str]:
    stmts = [
        f"DROP TABLE {SESSION_EVENTS};",
        f"DROP TABLE {USAGE_LEDGER};",
        f"ALTER TABLE {SESSION_EVENTS_PART} RENAME TO {SESSION_EVENTS};",
        f"ALTER TABLE {USAGE_LEDGER_PART} RENAME TO {USAGE_LEDGER};",
        f"ALTER SEQUENCE {USAGE_LEDGER_PART}_id_seq RENAME TO usage_ledger_id_seq;",
        f"ALTER INDEX {SESSION_EVENTS_PART}_pkey RENAME TO session_events_pkey;",
        f"ALTER INDEX {SESSION_EVENTS_PART}_session_id_id_key "
        "RENAME TO session_events_session_id_id_key;",
        f"ALTER INDEX {SESSION_EVENTS_PART}_type_idx RENAME TO session_events_type_idx;",
        f"ALTER INDEX {SESSION_EVENTS_PART}_workspace_session_seq_idx "
        "RENAME TO session_events_workspace_session_seq_idx;",
        f"ALTER INDEX {SESSION_EVENTS_PART}_workspace_session_thread_seq_idx "
        "RENAME TO session_events_workspace_session_thread_seq_idx;",
        f"ALTER INDEX {SESSION_EVENTS_PART}_primary_visible_idx "
        "RENAME TO session_events_primary_visible_idx;",
        f"ALTER INDEX {SESSION_EVENTS_PART}_allow_confirmation_idx "
        "RENAME TO session_events_allow_confirmation_idx;",
        f"ALTER TABLE {SESSION_EVENTS} RENAME CONSTRAINT "
        f"{SESSION_EVENTS_PART}_workspace_fk TO session_events_workspace_fk;",
        f"ALTER TABLE {SESSION_EVENTS} RENAME CONSTRAINT "
        f"{SESSION_EVENTS_PART}_workspace_session_fk TO session_events_workspace_session_fk;",
        f"ALTER POLICY {SESSION_EVENTS_PART}_workspace_isolation "
        f"ON {SESSION_EVENTS} RENAME TO session_events_workspace_isolation;",
        f"ALTER INDEX {USAGE_LEDGER_PART}_pkey RENAME TO usage_ledger_pkey;",
        f"ALTER INDEX {USAGE_LEDGER_PART}_workspace_id_attempt_id_key "
        "RENAME TO usage_ledger_workspace_id_attempt_id_key;",
        f"ALTER INDEX {USAGE_LEDGER_PART}_workspace_model_idx "
        "RENAME TO usage_ledger_workspace_model_idx;",
        f"ALTER INDEX {USAGE_LEDGER_PART}_workspace_recorded_idx "
        "RENAME TO usage_ledger_workspace_recorded_idx;",
        f"ALTER INDEX {USAGE_LEDGER_PART}_workspace_session_idx "
        "RENAME TO usage_ledger_workspace_session_idx;",
        f"ALTER TABLE {USAGE_LEDGER} RENAME CONSTRAINT "
        f"{USAGE_LEDGER_PART}_workspace_fk TO usage_ledger_workspace_id_fkey;",
        f"ALTER POLICY {USAGE_LEDGER_PART}_workspace_isolation "
        f"ON {USAGE_LEDGER} RENAME TO usage_ledger_workspace_isolation;",
    ]
    for i in range(partitions):
        stmts.append(
            f"ALTER TABLE {partition_name(SESSION_EVENTS_PART, i)} "
            f"RENAME TO {partition_name(SESSION_EVENTS, i)};"
        )
        stmts.append(
            f"ALTER TABLE {partition_name(USAGE_LEDGER_PART, i)} "
            f"RENAME TO {partition_name(USAGE_LEDGER, i)};"
        )
    return stmts


def transactional_rollback_check(psql: Psql, database: str, baseline_digest: dict,
                                 partitions: int) -> dict:
    started = time.monotonic()
    stmts = "\n".join(cutover_statements(partitions))
    output = psql.run(
        f"""
BEGIN;
{stmts}
SELECT 'cutover_relkind=' || (SELECT relkind::text FROM pg_class
  WHERE oid = '{SESSION_EVENTS}'::regclass);
SELECT 'cutover_events=' || count(*) FROM {SESSION_EVENTS};
SELECT 'cutover_usage=' || count(*) FROM {USAGE_LEDGER};
ROLLBACK;
""",
        database,
    )
    values = dict(line.split("=", 1) for line in output.splitlines() if "=" in line)
    if values.get("cutover_relkind") != "p":
        raise DryRunError(f"transactional cutover did not produce partitioned table: {values}")
    if values.get("cutover_events") != str(baseline_digest["session_events"]["rows"]):
        raise DryRunError("transactional cutover row count mismatch")
    if values.get("cutover_usage") != str(baseline_digest["usage_ledger"]["rows"]):
        raise DryRunError("transactional cutover usage row count mismatch")
    restored = psql.run(
        f"""
SELECT 'source_events_relkind=' || relkind::text FROM pg_class
  WHERE oid = '{SESSION_EVENTS}'::regclass;
SELECT 'source_usage_relkind=' || relkind::text FROM pg_class
  WHERE oid = '{USAGE_LEDGER}'::regclass;
SELECT 'shadow_events_relkind=' || relkind::text FROM pg_class
  WHERE oid = '{SESSION_EVENTS_PART}'::regclass;
""",
        database,
    )
    restored_values = dict(line.split("=", 1) for line in restored.splitlines() if "=" in line)
    if restored_values != {
        "source_events_relkind": "r",
        "source_usage_relkind": "r",
        "shadow_events_relkind": "p",
    }:
        raise DryRunError(f"rollback did not restore source tables: {restored_values}")
    if data_digest(psql, database, SESSION_EVENTS, USAGE_LEDGER) != baseline_digest:
        raise DryRunError("transactional rollback changed source data")
    return {
        "transactional_rollback_verified": True,
        "source_shape_restored": True,
        "shadow_partition_restored": True,
        "source_data_digest_unchanged": True,
        "duration_ms": round((time.monotonic() - started) * 1000, 1),
    }


def committed_cutover(psql: Psql, database: str, baseline_digest: dict,
                      partitions: int, expected_sequence_last: int,
                      expected_acl: dict) -> dict:
    started = time.monotonic()
    stmts = "\n".join(cutover_statements(partitions))
    psql.run(f"BEGIN;\n{stmts}\nCOMMIT;", database)
    if data_digest(psql, database, SESSION_EVENTS, USAGE_LEDGER) != baseline_digest:
        raise DryRunError("data digest mismatch after committed cutover")
    shape = psql.run(
        f"""
SELECT 'events_relkind=' || relkind::text FROM pg_class WHERE oid = '{SESSION_EVENTS}'::regclass;
SELECT 'usage_relkind=' || relkind::text FROM pg_class WHERE oid = '{USAGE_LEDGER}'::regclass;
SELECT 'events_children=' || count(*) FROM pg_inherits
  WHERE inhparent = '{SESSION_EVENTS}'::regclass;
SELECT 'usage_children=' || count(*) FROM pg_inherits
  WHERE inhparent = '{USAGE_LEDGER}'::regclass;
SELECT 'usage_seq=' || pg_get_serial_sequence('{USAGE_LEDGER}', 'id');
SELECT 'usage_seq_state=' || last_value || ':' || is_called FROM usage_ledger_id_seq;
""",
        database,
    )
    values = dict(line.split("=", 1) for line in shape.splitlines() if "=" in line)
    seq_state = values.pop("usage_seq_state", "0:false")
    cutover_last_raw, cutover_called = seq_state.split(":", 1)
    cutover_last = int(cutover_last_raw)
    if values != {
        "events_relkind": "p",
        "usage_relkind": "p",
        "events_children": str(partitions),
        "usage_children": str(partitions),
        "usage_seq": "public.usage_ledger_id_seq",
    }:
        raise DryRunError(f"unexpected post-cutover shape: {values}")
    if (cutover_called != "true" or cutover_last < expected_sequence_last
            or cutover_last <= baseline_digest["usage_ledger"]["rows"]):
        raise DryRunError(
            f"post-cutover sequence state {seq_state} does not preserve source "
            f"last_value {expected_sequence_last}"
        )
    relations = [SESSION_EVENTS, USAGE_LEDGER] + [
        partition_name(SESSION_EVENTS, i) for i in range(partitions)
    ] + [
        partition_name(USAGE_LEDGER, i) for i in range(partitions)
    ] + ["usage_ledger_id_seq"]
    post_acl = capture_acl(psql, database, relations)
    for relation in relations[:-1]:
        if post_acl.get(relation) != expected_acl["table_acl"]:
            raise DryRunError(
                f"post-cutover ACL mismatch on {relation}: {post_acl.get(relation)!r} "
                f"!= {expected_acl['table_acl']!r}"
            )
    if post_acl.get("usage_ledger_id_seq") != expected_acl["sequence_acl"]:
        raise DryRunError(
            f"post-cutover sequence ACL mismatch: {post_acl.get('usage_ledger_id_seq')!r}"
        )
    expected_usage_rows = baseline_digest["usage_ledger"]["rows"]
    insert = psql.run(
        f"""
BEGIN;
INSERT INTO {USAGE_LEDGER}
  (workspace_id, session_id, attempt_id, provider_id, model)
VALUES ('ws_dryrun_a', 'ses_dryrun_a1', 'att_post_cutover', 'p', 'm');
SELECT 'next_id=' || currval('usage_ledger_id_seq');
ROLLBACK;
""",
        database,
    )
    next_id = int(insert.split("=", 1)[1]) if "next_id=" in insert else -1
    if next_id != cutover_last + 1 or next_id <= expected_usage_rows:
        raise DryRunError(
            f"usage_ledger sequence did not preserve next id after cutover: "
            f"expected {cutover_last + 1}, got {next_id}"
        )
    return {
        "committed_cutover_verified": True,
        "partitioned_relkind": True,
        "partition_children": partitions * 2,
        "source_sequence_last_value": expected_sequence_last,
        "cutover_sequence_last_value": cutover_last,
        "next_id_after_cutover": next_id,
        "sequence_preserved": True,
        "acl_preserved_after_cutover": True,
        "data_digest_unchanged": True,
        "duration_ms": round((time.monotonic() - started) * 1000, 1),
    }


def reverse_migration_sql() -> str:
    return f"""
BEGIN;
LOCK TABLE {SESSION_EVENTS}, {USAGE_LEDGER} IN ACCESS EXCLUSIVE MODE;
CREATE TABLE session_events_restored (
    workspace_id text NOT NULL,
    session_id text NOT NULL,
    seq bigint NOT NULL,
    id text NOT NULL,
    thread_id text,
    type text NOT NULL,
    data jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    schema_version smallint NOT NULL DEFAULT 1,
    provider_event_id text,
    primary_visible boolean NOT NULL DEFAULT true,
    PRIMARY KEY (session_id, seq),
    UNIQUE (session_id, id)
);
INSERT INTO session_events_restored
  (workspace_id, session_id, seq, id, thread_id, type, data, created_at,
   schema_version, provider_event_id, primary_visible)
SELECT workspace_id, session_id, seq, id, thread_id, type, data, created_at,
       schema_version, provider_event_id, primary_visible
FROM {SESSION_EVENTS};
CREATE INDEX session_events_restored_type_idx
  ON session_events_restored (session_id, type, seq);
CREATE INDEX session_events_restored_workspace_session_seq_idx
  ON session_events_restored (workspace_id, session_id, seq);
CREATE INDEX session_events_restored_workspace_session_thread_seq_idx
  ON session_events_restored (workspace_id, session_id, thread_id, seq);
CREATE INDEX session_events_restored_primary_visible_idx
  ON session_events_restored (workspace_id, session_id, seq)
  WHERE primary_visible;
CREATE INDEX session_events_restored_allow_confirmation_idx
  ON session_events_restored (workspace_id, session_id, (data->>'tool_use_id'))
  WHERE type = 'user.tool_confirmation' AND data->>'result' = 'allow';

CREATE TABLE usage_ledger_restored (
    id bigserial,
    workspace_id text NOT NULL,
    session_id text NOT NULL,
    attempt_id text NOT NULL,
    provider_id text NOT NULL,
    model text NOT NULL,
    input_tokens bigint NOT NULL DEFAULT 0,
    output_tokens bigint NOT NULL DEFAULT 0,
    cache_read_input_tokens bigint NOT NULL DEFAULT 0,
    cache_creation_input_tokens bigint NOT NULL DEFAULT 0,
    cost_micros bigint NOT NULL DEFAULT 0,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id),
    UNIQUE (attempt_id)
);
INSERT INTO usage_ledger_restored
  (id, workspace_id, session_id, attempt_id, provider_id, model, input_tokens,
   output_tokens, cache_read_input_tokens, cache_creation_input_tokens,
   cost_micros, recorded_at)
SELECT id, workspace_id, session_id, attempt_id, provider_id, model, input_tokens,
       output_tokens, cache_read_input_tokens, cache_creation_input_tokens,
       cost_micros, recorded_at
FROM {USAGE_LEDGER};
SELECT setval('usage_ledger_restored_id_seq',
              GREATEST(last_value,
                       (SELECT COALESCE(MAX(id), 1) FROM usage_ledger_restored)),
              is_called)
FROM usage_ledger_id_seq;
CREATE INDEX usage_ledger_restored_workspace_recorded_idx
  ON usage_ledger_restored (workspace_id, recorded_at DESC, id DESC);
CREATE INDEX usage_ledger_restored_workspace_session_idx
  ON usage_ledger_restored (workspace_id, session_id, recorded_at DESC, id DESC);
CREATE INDEX usage_ledger_restored_workspace_model_idx
  ON usage_ledger_restored (workspace_id, provider_id, model, recorded_at DESC);

DROP TABLE {SESSION_EVENTS};
DROP TABLE {USAGE_LEDGER};
ALTER TABLE session_events_restored RENAME TO session_events;
ALTER TABLE usage_ledger_restored RENAME TO usage_ledger;
ALTER SEQUENCE usage_ledger_restored_id_seq RENAME TO usage_ledger_id_seq;
ALTER TABLE session_events RENAME CONSTRAINT session_events_restored_pkey
  TO session_events_pkey;
ALTER TABLE session_events RENAME CONSTRAINT session_events_restored_session_id_id_key
  TO session_events_session_id_id_key;
ALTER INDEX session_events_restored_type_idx RENAME TO session_events_type_idx;
ALTER INDEX session_events_restored_workspace_session_seq_idx
  RENAME TO session_events_workspace_session_seq_idx;
ALTER INDEX session_events_restored_workspace_session_thread_seq_idx
  RENAME TO session_events_workspace_session_thread_seq_idx;
ALTER INDEX session_events_restored_primary_visible_idx
  RENAME TO session_events_primary_visible_idx;
ALTER INDEX session_events_restored_allow_confirmation_idx
  RENAME TO session_events_allow_confirmation_idx;
ALTER TABLE session_events ADD CONSTRAINT session_events_workspace_fk
  FOREIGN KEY (workspace_id) REFERENCES workspaces (id) ON DELETE CASCADE NOT VALID;
ALTER TABLE session_events ADD CONSTRAINT session_events_workspace_session_fk
  FOREIGN KEY (workspace_id, session_id) REFERENCES sessions (workspace_id, id)
  ON DELETE CASCADE NOT VALID;
ALTER TABLE usage_ledger RENAME CONSTRAINT usage_ledger_restored_pkey
  TO usage_ledger_pkey;
ALTER TABLE usage_ledger RENAME CONSTRAINT usage_ledger_restored_attempt_id_key
  TO usage_ledger_attempt_id_key;
ALTER INDEX usage_ledger_restored_workspace_recorded_idx
  RENAME TO usage_ledger_workspace_recorded_idx;
ALTER INDEX usage_ledger_restored_workspace_session_idx
  RENAME TO usage_ledger_workspace_session_idx;
ALTER INDEX usage_ledger_restored_workspace_model_idx
  RENAME TO usage_ledger_workspace_model_idx;
ALTER TABLE usage_ledger ADD CONSTRAINT usage_ledger_workspace_id_fkey
  FOREIGN KEY (workspace_id) REFERENCES workspaces (id) ON DELETE CASCADE;

ALTER TABLE session_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE session_events FORCE ROW LEVEL SECURITY;
CREATE POLICY session_events_workspace_isolation ON session_events
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));
ALTER TABLE usage_ledger ENABLE ROW LEVEL SECURITY;
ALTER TABLE usage_ledger FORCE ROW LEVEL SECURITY;
CREATE POLICY usage_ledger_workspace_isolation ON usage_ledger
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));
COMMIT;
"""


def schema_equivalent(baseline: dict, current: dict) -> bool:
    def cols(cat: dict, table: str) -> list[tuple]:
        return [
            column_signature(e) for e in cat["columns"] if e["table_name"] == table
        ]

    def cons(cat: dict, table: str) -> list[tuple]:
        return sorted(
            (e["conname"], e["contype"], e["convalidated"], normalize_def(e["def"]))
            for e in cat["constraints"]
            if e["table_name"] == table
        )

    def idx(cat: dict, table: str) -> list[tuple]:
        return sorted(
            (e["indexname"], normalize_index(e["indexdef"]))
            for e in cat["indexes"]
            if e["tablename"] == table
        )

    def rls(cat: dict, table: str) -> tuple:
        row = [e for e in cat["rls"] if e["relname"] == table]
        return (
            bool(row) and row[0]["relrowsecurity"] and row[0]["relforcerowsecurity"],
            sorted(
                (e["policyname"], e["cmd"], e["qual"], e["with_check"])
                for e in cat["policies"]
                if e["tablename"] == table
            ),
        )

    for table in (SESSION_EVENTS, USAGE_LEDGER):
        if cols(baseline, table) != cols(current, table):
            return False
        if cons(baseline, table) != cons(current, table):
            return False
        if idx(baseline, table) != idx(current, table):
            return False
        if rls(baseline, table) != rls(current, table):
            return False
    return True


def reverse_migration_check(psql: Psql, database: str, baseline: dict,
                            baseline_digest: dict, app_role: str,
                            expected_acl: dict) -> dict:
    started = time.monotonic()
    sequence_before = sequence_state(psql, database, "usage_ledger_id_seq")
    psql.run(reverse_migration_sql(), database)
    if data_digest(psql, database, SESSION_EVENTS, USAGE_LEDGER) != baseline_digest:
        raise DryRunError("reverse migration changed data digest")
    sequence_after = sequence_state(psql, database, "usage_ledger_id_seq")
    if sequence_after != sequence_before:
        raise DryRunError(
            f"reverse migration changed sequence state: {sequence_before} -> {sequence_after}"
        )
    current = catalog(psql, database, [SESSION_EVENTS, USAGE_LEDGER])
    if not schema_equivalent(baseline, current):
        raise DryRunError("reverse migration schema does not match original schema")
    shape = psql.run(
        f"""
SELECT 'events_relkind=' || relkind::text FROM pg_class WHERE oid = '{SESSION_EVENTS}'::regclass;
SELECT 'usage_relkind=' || relkind::text FROM pg_class WHERE oid = '{USAGE_LEDGER}'::regclass;
SELECT 'leftover_partitions=' || count(*) FROM pg_class
  WHERE relnamespace = 'public'::regnamespace AND relname LIKE '%_part%';
""",
        database,
    )
    values = dict(line.split("=", 1) for line in shape.splitlines() if "=" in line)
    if values != {
        "events_relkind": "r",
        "usage_relkind": "r",
        "leftover_partitions": "0",
    }:
        raise DryRunError(f"reverse migration shape mismatch: {values}")
    grant_app_acl(
        psql, database, [SESSION_EVENTS, USAGE_LEDGER],
        ["usage_ledger_id_seq"], app_role,
    )
    restored_acl = capture_acl(
        psql, database, [SESSION_EVENTS, USAGE_LEDGER, "usage_ledger_id_seq"]
    )
    if (restored_acl[SESSION_EVENTS] != expected_acl["table_acl"]
            or restored_acl[USAGE_LEDGER] != expected_acl["table_acl"]
            or restored_acl["usage_ledger_id_seq"] != expected_acl["sequence_acl"]):
        raise DryRunError(f"reverse migration ACL mismatch: {restored_acl}")
    return {
        "reverse_migration_verified": True,
        "ordinary_tables_restored": True,
        "schema_matches_original_catalog": True,
        "indexes_constraints_rls_policies_restored": True,
        "sequence_state_preserved": True,
        "acl_restored": True,
        "write_fence": (
            "Locks session_events and usage_ledger in ACCESS EXCLUSIVE mode at the "
            "start of the reverse transaction; dry-run dataset is idle."
        ),
        "data_digest_unchanged": True,
        "duration_ms": round((time.monotonic() - started) * 1000, 1),
    }


def admin_database_name(url: str) -> str:
    name = urllib.parse.unquote(urllib.parse.urlsplit(url).path.lstrip("/").split("/")[0])
    return name or "postgres"


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--admin-url",
        default=os.environ.get("MA_DATABASE_URL", ""),
        help="Admin PostgreSQL URL used only to create/drop the isolated temp database "
             "(defaults to MA_DATABASE_URL).",
    )
    parser.add_argument("--report", default="", help="Write the JSON evidence report (must not exist).")
    parser.add_argument("--keep-temp", action="store_true", help="Keep the temporary database for inspection.")
    parser.add_argument(
        "--partitions",
        type=int,
        default=DEFAULT_PARTITIONS,
        help=f"Hash partitions per table for the dry run (default {DEFAULT_PARTITIONS}).",
    )
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    if not args.admin_url:
        print("--admin-url or MA_DATABASE_URL is required", file=sys.stderr)
        return 2
    if args.partitions < 1 or args.partitions > 64:
        print("--partitions must be between 1 and 64", file=sys.stderr)
        return 2
    report_path = Path(args.report) if args.report else None
    if report_path and report_path.exists():
        print(f"report file already exists: {report_path}", file=sys.stderr)
        return 2

    suffix = f"{os.getpid()}_{secrets.token_hex(4)}"
    database = f"runtide_partition_dryrun_{suffix}".lower()
    restore_db = f"runtide_partition_restore_{suffix}".lower()
    app_role = f"runtide_partition_app_{suffix}".lower()
    psql = Psql(args.admin_url)
    admin_db = admin_database_name(args.admin_url)
    temp_created = False
    role_created = False
    report: dict = {"format": "runtide.partition-dryrun.v1", "generated_at": utc_now(),
                    "overall": "fail"}
    started = time.monotonic()
    try:
        psql.run(f"CREATE ROLE {quote_ident(app_role)} NOLOGIN;", admin_db)
        role_created = True
        psql.run(f"CREATE DATABASE {quote_ident(database)};", admin_db)
        temp_created = True

        report["postgres_version"] = psql.scalar("SELECT version();", database)
        report["isolation"] = {
            "temporary_database": True,
            "temporary_role": True,
            "production_tables_modified": False,
            "shared_database_writes": False,
            "cluster_admin_ddl": [
                "CREATE ROLE <temporary NOLOGIN role>",
                "CREATE DATABASE <temporary database>",
                "DROP DATABASE/DROP ROLE <temporary resources>",
            ],
            "temporary_resources_dropped": False,
        }
        report["design"] = {
            "session_events": {
                "partition_key": "HASH (session_id)",
                "partitions": args.partitions,
                "primary_key": ["session_id", "seq"],
                "unique_constraints": [["session_id", "id"]],
                "constraint_changes": [],
            },
            "usage_ledger": {
                "partition_key": "HASH (workspace_id)",
                "partitions": args.partitions,
                "primary_key": ["id", "workspace_id"],
                "unique_constraints": [["workspace_id", "attempt_id"]],
                "constraint_changes": [
                    "PRIMARY KEY (id) -> PRIMARY KEY (id, workspace_id)",
                    "UNIQUE (attempt_id) -> UNIQUE (workspace_id, attempt_id)",
                    "ON CONFLICT (attempt_id) -> ON CONFLICT (workspace_id, attempt_id)",
                ],
            },
            "cold_archive_boundary": (
                "Partition boundaries are hash-based, not time-based. Cold-archive eligibility "
                "remains logical: session_events follow archived/terminated session retention "
                "and deletion tombstones; usage_ledger has no deletion policy today and remains "
                "hot until a future retention/archive contract defines one."
            ),
        }

        report["migrations"] = migrations(psql, database)
        baseline_catalog = catalog(psql, database, [SESSION_EVENTS, USAGE_LEDGER])
        seed_data(psql, database)
        baseline_digest = data_digest(psql, database, SESSION_EVENTS, USAGE_LEDGER)

        grant_app_acl(
            psql, database, [SESSION_EVENTS, USAGE_LEDGER],
            ["usage_ledger_id_seq"], app_role,
        )
        source_acl = capture_acl(
            psql, database, [SESSION_EVENTS, USAGE_LEDGER, "usage_ledger_id_seq"]
        )
        if source_acl[SESSION_EVENTS] != source_acl[USAGE_LEDGER]:
            raise DryRunError(f"source table ACLs differ unexpectedly: {source_acl}")
        expected_acl = {
            "table_acl": source_acl[SESSION_EVENTS],
            "sequence_acl": source_acl["usage_ledger_id_seq"],
            "source_tables": {
                SESSION_EVENTS: source_acl[SESSION_EVENTS],
                USAGE_LEDGER: source_acl[USAGE_LEDGER],
            },
        }

        create_shadow_sql(psql, database, args.partitions)
        shadow_tables = [SESSION_EVENTS_PART, USAGE_LEDGER_PART] + [
            partition_name(SESSION_EVENTS_PART, i) for i in range(args.partitions)
        ] + [
            partition_name(USAGE_LEDGER_PART, i) for i in range(args.partitions)
        ]
        grant_app_acl(
            psql, database, shadow_tables,
            [f"{USAGE_LEDGER_PART}_id_seq"], app_role,
        )
        shadow_acl = capture_acl(
            psql, database, shadow_tables + [f"{USAGE_LEDGER_PART}_id_seq"]
        )
        for relation in shadow_tables:
            if shadow_acl.get(relation) != expected_acl["table_acl"]:
                raise DryRunError(
                    f"shadow ACL reapplication mismatch on {relation}: "
                    f"{shadow_acl.get(relation)!r} != {expected_acl['table_acl']!r}"
                )
        if shadow_acl.get(f"{USAGE_LEDGER_PART}_id_seq") != expected_acl["sequence_acl"]:
            raise DryRunError("shadow sequence ACL reapplication mismatch")
        report["acl"] = {
            "source_tables": expected_acl["source_tables"],
            "source_sequence": expected_acl["sequence_acl"],
            "reapplied_to_shadow": True,
            "shadow_parent_and_partitions_match_source": True,
            "sequence_acl_matches_source": True,
            "acl_reapplied_verified": True,
        }
        report["backfill"] = backfill(psql, database)
        shadow_digest = data_digest(psql, database, SESSION_EVENTS_PART, USAGE_LEDGER_PART)
        if shadow_digest != baseline_digest:
            raise DryRunError("backfill digest mismatch")
        report["data"] = {
            "session_events_rows": baseline_digest["session_events"]["rows"],
            "usage_ledger_rows": baseline_digest["usage_ledger"]["rows"],
            "source_md5": {
                "session_events": baseline_digest["session_events"]["md5"],
                "usage_ledger": baseline_digest["usage_ledger"]["md5"],
            },
            "backfill_digest_matches": True,
            "partition_distribution": psql.json(
                "SELECT json_agg(row_to_json(t)) FROM (SELECT tableoid::regclass::text AS partition, "
                f"count(*)::int AS rows FROM {SESSION_EVENTS_PART} GROUP BY 1 ORDER BY 1) t",
                database,
            ),
        }
        report["foreign_key_preflight"] = source_fk_preflight(psql, database)
        report["schema_compatibility"] = check_schema_compatibility(
            psql, database, baseline_catalog, args.partitions
        )
        report["rls"] = rls_checks(psql, database, app_role, args.partitions)
        report["foreign_keys_and_conflicts"] = fk_and_conflict_checks(psql, database)
        report["query_plans"] = explain_checks(
            psql, database, app_role, SESSION_EVENTS_PART, USAGE_LEDGER_PART, args.partitions
        )
        report["partition_maintenance"] = maintenance_checks(psql, database, args.partitions)
        report["backup_restore"] = backup_restore_check(
            psql, args.admin_url, database, restore_db, admin_db, expected_acl
        )
        report["cutover_rollback"] = transactional_rollback_check(
            psql, database, baseline_digest, args.partitions
        )
        report["committed_cutover"] = committed_cutover(
            psql, database, baseline_digest, args.partitions,
            report["backfill"]["shadow_sequence_last_value"], expected_acl,
        )
        report["post_cutover_query_plans"] = explain_checks(
            psql, database, app_role, SESSION_EVENTS, USAGE_LEDGER, args.partitions
        )
        report["reverse_migration_rollback"] = reverse_migration_check(
            psql, database, baseline_catalog, baseline_digest, app_role, expected_acl
        )
        report["checks"] = [
            "migrations_applied",
            "foreign_key_preflight",
            "backfill_digest_match",
            "schema_compatibility",
            "acl_reapplication",
            "sequence_preservation",
            "rls_parent_and_partitions",
            "foreign_keys_and_on_conflict",
            "query_plan_pruning",
            "partition_maintenance",
            "backup_restore",
            "transactional_rollback",
            "committed_cutover",
            "reverse_migration_rollback",
        ]
        if not args.keep_temp:
            cleanup = cleanup_temp_resources(psql, admin_db, database, app_role)
            temp_created = not cleanup["database_absent"]
            role_created = not cleanup["role_absent"]
            report["isolation"]["cleanup_verification"] = cleanup
            report["isolation"]["temporary_resources_dropped"] = cleanup[
                "temporary_resources_dropped"
            ]
            if not cleanup["temporary_resources_dropped"]:
                raise DryRunError(
                    f"temporary resources were not fully removed: {cleanup}"
                )
        else:
            report["isolation"]["temporary_resources_dropped"] = False
            report["kept_resources"] = {"database": database, "app_role": app_role}
        report["overall"] = "pass"
        report["duration_ms"] = round((time.monotonic() - started) * 1000, 1)
        if report_path:
            report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n",
                                   encoding="utf-8")
        print(json.dumps({
            "overall": "pass",
            "report": str(report_path) if report_path else None,
            "migrations_applied": report["migrations"]["applied"],
            "partitions": args.partitions,
            "duration_ms": report["duration_ms"],
        }, sort_keys=True))
        return 0
    except DryRunError as error:
        report["error"] = redact(str(error))
        if report_path and not report_path.exists():
            report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n",
                                   encoding="utf-8")
        print(f"partition dry-run failed: {redact(str(error))}", file=sys.stderr)
        return 1
    finally:
        if not args.keep_temp:
            if temp_created:
                psql.run(
                    f"DROP DATABASE IF EXISTS {quote_ident(database)} WITH (FORCE);",
                    admin_db,
                    check=False,
                )
            if role_created:
                psql.run(
                    f"DROP ROLE IF EXISTS {quote_ident(app_role)};",
                    admin_db,
                    check=False,
                )


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
