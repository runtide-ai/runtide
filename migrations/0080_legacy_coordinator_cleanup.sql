-- SPDX-License-Identifier: Apache-2.0

-- Remove the legacy `multiagent.type = "coordinator"` rows (ADR 0072, ADR 0074).
--
-- Coordinator agents have been rejected on create and update since ADR 0072; historical rows
-- stayed readable read-only until this release, which removes that projection. This migration
-- rewrites every stored coordinator configuration and session snapshot to a canonical
-- `multiagent_20261001` object with `subagents`, `workflows`, and `advisor` disabled: the agent
-- keeps its model, system prompt, tools, and execution settings, drops the legacy `agents`
-- roster, and runs single-thread. Delegation is expressed again with
-- `multiagent.subagents.predefined_agents`.
--
-- Migration role requirement: `agent_versions` and `sessions` have FORCE ROW LEVEL SECURITY, so a
-- role that is neither superuser nor BYPASSRLS, and does not own the tables, would silently
-- update zero rows. The guard below fails with an actionable error instead.

DO $$
DECLARE
    role_is_super boolean;
    role_bypass_rls boolean;
    owns_tables boolean;
BEGIN
    SELECT r.rolsuper, r.rolbypassrls
      INTO role_is_super, role_bypass_rls
      FROM pg_roles r
     WHERE r.rolname = current_user;
    IF COALESCE(role_is_super, false) OR COALESCE(role_bypass_rls, false) THEN
        RETURN;
    END IF;
    SELECT bool_and(pg_has_role(current_user, c.relowner, 'MEMBER'))
      INTO owns_tables
      FROM pg_class c
     WHERE c.oid IN (to_regclass('agent_versions'), to_regclass('sessions'));
    IF NOT COALESCE(owns_tables, false) THEN
        RAISE EXCEPTION 'migration 0080 role % cannot rewrite agent_versions or sessions under FORCE ROW LEVEL SECURITY; run migrations as the table owner, a member of the owner role, or a BYPASSRLS/superuser role',
            current_user;
    END IF;
END
$$;

UPDATE agent_versions
SET config = jsonb_set(
    config,
    '{multiagent}',
    '{"type":"multiagent_20261001","subagents":{"type":"disabled"},"workflows":{"type":"disabled"},"advisor":{"type":"disabled"}}'::jsonb,
    true
)
WHERE config->'multiagent'->>'type' = 'coordinator';

UPDATE sessions
SET agent_snapshot = jsonb_set(
    agent_snapshot,
    '{multiagent}',
    '{"type":"multiagent_20261001","subagents":{"type":"disabled"},"workflows":{"type":"disabled"},"advisor":{"type":"disabled"}}'::jsonb,
    true
)
WHERE agent_snapshot->'multiagent'->>'type' = 'coordinator';
