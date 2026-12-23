-- SPDX-License-Identifier: Apache-2.0

-- Global human identity, workspace membership, and workspace invitations.
--
-- Expand-only migration: introduces global `users`/`user_identities`, workspace-
-- owned `workspace_memberships`/`workspace_invitations`, `workspaces.archived_at`,
-- deterministic OIDC identity normalization/derivation helpers, the
-- non-provisioning identity resolver, and the current-workspace member-list
-- projection. Existing mapped human principals are backfilled into global users
-- and memberships; unmapped legacy `kind='user'` principals become
-- `service_account` principals; mapped non-user, partial, invalid, duplicate, or
-- colliding identity data fails the migration transaction loudly.
--
-- Migration role requirement: the backfill reads forced-RLS tables
-- (`principals`, `principal_roles`). The role must be the table owner (or a
-- member of the owner role), a superuser, or have BYPASSRLS. A non-bypass owner
-- temporarily disables FORCE ROW LEVEL SECURITY for this transaction and
-- restores it before commit; any failure rolls the whole transaction back.

-- Check the role before any DDL so a non-owner, non-BYPASSRLS role fails with
-- an actionable error and rolls back the whole migration transaction.
DO $$
DECLARE
    role_is_super boolean;
    role_bypass_rls boolean;
    owns_principals boolean;
BEGIN
    SELECT r.rolsuper, r.rolbypassrls
      INTO role_is_super, role_bypass_rls
      FROM pg_roles r
     WHERE r.rolname = current_user;
    IF COALESCE(role_is_super, false) OR COALESCE(role_bypass_rls, false) THEN
        RETURN;
    END IF;
    SELECT pg_has_role(current_user, c.relowner, 'MEMBER')
      INTO owns_principals
      FROM pg_class c
     WHERE c.oid = to_regclass('principals');
    IF NOT COALESCE(owns_principals, false) THEN
        RAISE EXCEPTION 'migration 0054 role % cannot read principals under FORCE ROW LEVEL SECURITY; run migrations as the table owner, a member of the owner role, or a BYPASSRLS/superuser role',
            current_user;
    END IF;
END
$$;

ALTER TABLE workspaces
    ADD COLUMN archived_at timestamptz;

ALTER TABLE principals
    ADD CONSTRAINT principals_workspace_id_id_key UNIQUE (workspace_id, id);

CREATE TABLE users (
    id text PRIMARY KEY,
    display_name text NOT NULL,
    email text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE user_identities (
    user_id text NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    issuer text NOT NULL,
    subject text NOT NULL,
    email text,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (issuer, subject)
);
CREATE INDEX user_identities_user_idx ON user_identities (user_id);

CREATE TABLE workspace_memberships (
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    user_id text NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    principal_id text NOT NULL REFERENCES principals (id),
    created_at timestamptz NOT NULL DEFAULT now(),
    joined_at timestamptz NOT NULL DEFAULT now(),
    removed_at timestamptz,
    PRIMARY KEY (workspace_id, user_id),
    UNIQUE (principal_id),
    CONSTRAINT workspace_memberships_workspace_principal_fk
        FOREIGN KEY (workspace_id, principal_id)
        REFERENCES principals (workspace_id, id)
);
CREATE INDEX workspace_memberships_user_idx
    ON workspace_memberships (user_id);

CREATE TABLE workspace_invitations (
    id text PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    role text NOT NULL CHECK (role IN ('owner', 'admin', 'developer')),
    token_hash bytea NOT NULL UNIQUE,
    created_by_user_id text REFERENCES users (id),
    created_by_principal_id text NOT NULL,
    created_by_display_name text NOT NULL,
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz,
    accepted_at timestamptz,
    accepted_by_user_id text REFERENCES users (id),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT workspace_invitations_workspace_principal_fk
        FOREIGN KEY (workspace_id, created_by_principal_id)
        REFERENCES principals (workspace_id, id)
);
CREATE INDEX workspace_invitations_pending_idx
    ON workspace_invitations (workspace_id, expires_at)
    WHERE accepted_at IS NULL AND revoked_at IS NULL;

-- Returns true when the text contains an ASCII control character
-- (0x00..=0x1F or 0x7F). Internal helper for identity normalization.
CREATE OR REPLACE FUNCTION runtide_has_ascii_control(p_value text)
RETURNS boolean
LANGUAGE plpgsql
IMMUTABLE
SET search_path = public, pg_temp
AS $$
DECLARE
    v_index integer;
    v_code integer;
BEGIN
    IF p_value IS NULL OR p_value = '' THEN
        RETURN false;
    END IF;
    FOR v_index IN 1..char_length(p_value) LOOP
        v_code := ascii(substr(p_value, v_index, 1));
        IF v_code <= 31 OR v_code = 127 THEN
            RETURN true;
        END IF;
    END LOOP;
    RETURN false;
END
$$;

-- OIDC identity normalization: reject ASCII control characters first, trim
-- ASCII space only (never Unicode whitespace), strip trailing '/' from issuer,
-- and reject an empty result. These helpers are shared with Rust normalization.
CREATE OR REPLACE FUNCTION runtide_normalize_oidc_issuer(p_value text)
RETURNS text
LANGUAGE plpgsql
IMMUTABLE
SET search_path = public, pg_temp
AS $$
DECLARE
    v_value text;
BEGIN
    IF p_value IS NULL THEN
        RAISE EXCEPTION 'OIDC issuer is required' USING ERRCODE = '22023';
    END IF;
    IF runtide_has_ascii_control(p_value) THEN
        RAISE EXCEPTION 'OIDC issuer must not contain ASCII control characters'
            USING ERRCODE = '22023';
    END IF;
    v_value := rtrim(btrim(p_value, ' '), '/');
    IF v_value = '' THEN
        RAISE EXCEPTION 'OIDC issuer must not be empty' USING ERRCODE = '22023';
    END IF;
    RETURN v_value;
END
$$;

CREATE OR REPLACE FUNCTION runtide_normalize_oidc_subject(p_value text)
RETURNS text
LANGUAGE plpgsql
IMMUTABLE
SET search_path = public, pg_temp
AS $$
DECLARE
    v_value text;
BEGIN
    IF p_value IS NULL THEN
        RAISE EXCEPTION 'OIDC subject is required' USING ERRCODE = '22023';
    END IF;
    IF runtide_has_ascii_control(p_value) THEN
        RAISE EXCEPTION 'OIDC subject must not contain ASCII control characters'
            USING ERRCODE = '22023';
    END IF;
    v_value := btrim(p_value, ' ');
    IF v_value = '' THEN
        RAISE EXCEPTION 'OIDC subject must not be empty' USING ERRCODE = '22023';
    END IF;
    RETURN v_value;
END
$$;

-- Deterministic global user identifier: 'usr_' + first 32 lowercase hex chars
-- of SHA-256("runtide/user/v1" || 0x00 || issuer || 0x00 || subject).
-- Callers pass normalized issuer/subject values.
CREATE OR REPLACE FUNCTION runtide_derive_user_id(p_issuer text, p_subject text)
RETURNS text
LANGUAGE sql
IMMUTABLE
SET search_path = public, pg_temp
AS $$
    SELECT 'usr_' || substr(
        encode(
            sha256(
                convert_to('runtide/user/v1', 'UTF8')
                || decode('00', 'hex')
                || convert_to(p_issuer, 'UTF8')
                || decode('00', 'hex')
                || convert_to(p_subject, 'UTF8')
            ),
            'hex'
        ),
        1,
        32
    )
$$;

-- Non-provisioning global identity resolution. Accepts only verified identity
-- inputs; creates the global user and identity mapping on first sight and
-- never creates a Workspace, principal, membership, or viewer. Existing
-- stored mappings are trusted. A seeded orphan user row or a derived-id
-- collision raises instead of silently merging.
CREATE OR REPLACE FUNCTION runtide_identity_resolve(
    p_issuer text,
    p_subject text,
    p_display_name text
)
RETURNS TABLE (
    user_id text,
    display_name text
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
DECLARE
    v_issuer text;
    v_subject text;
    v_display_name text;
    v_user_id text;
    v_existing_display text;
    v_inserted integer := 0;
    v_owner text;
    v_other_owner text;
    v_stored_user_id text;
BEGIN
    v_issuer := runtide_normalize_oidc_issuer(p_issuer);
    v_subject := runtide_normalize_oidc_subject(p_subject);
    v_display_name := COALESCE(NULLIF(btrim(p_display_name), ''), v_subject);

    SELECT ui.user_id
      INTO v_user_id
      FROM user_identities ui
     WHERE ui.issuer = v_issuer
       AND ui.subject = v_subject;
    IF v_user_id IS NOT NULL THEN
        SELECT u.display_name
          INTO v_existing_display
          FROM users u
         WHERE u.id = v_user_id;
        IF v_existing_display IS NULL THEN
            RAISE EXCEPTION 'identity mapping for issuer % subject % references missing user %',
                v_issuer, v_subject, v_user_id;
        END IF;
        user_id := v_user_id;
        display_name := v_existing_display;
        RETURN NEXT;
        RETURN;
    END IF;

    v_user_id := runtide_derive_user_id(v_issuer, v_subject);
    INSERT INTO users (id, display_name, created_at, updated_at)
    VALUES (v_user_id, v_display_name, now(), now())
    ON CONFLICT (id) DO NOTHING;
    GET DIAGNOSTICS v_inserted = ROW_COUNT;

    IF v_inserted = 0 THEN
        -- A concurrent request may have inserted the same identity; converge
        -- only when the existing derived-id user is owned by this identity.
        SELECT ui.user_id
          INTO v_owner
          FROM user_identities ui
         WHERE ui.issuer = v_issuer
           AND ui.subject = v_subject;
        IF v_owner IS NULL OR v_owner <> v_user_id THEN
            RAISE EXCEPTION 'global user id % derived for identity %/% collides with an existing user not owned by this identity',
                v_user_id, v_issuer, v_subject;
        END IF;
        SELECT u.display_name
          INTO v_existing_display
          FROM users u
         WHERE u.id = v_user_id;
        IF v_existing_display IS NULL THEN
            RAISE EXCEPTION 'global user % is missing after identity conflict read', v_user_id;
        END IF;
        user_id := v_user_id;
        display_name := v_existing_display;
        RETURN NEXT;
        RETURN;
    END IF;

    SELECT ui.user_id
      INTO v_other_owner
      FROM user_identities ui
     WHERE ui.user_id = v_user_id
       AND (ui.issuer <> v_issuer OR ui.subject <> v_subject)
     LIMIT 1;
    IF v_other_owner IS NOT NULL THEN
        RAISE EXCEPTION 'global user id % derived for identity %/% is already owned by a different identity',
            v_user_id, v_issuer, v_subject;
    END IF;

    INSERT INTO user_identities (user_id, issuer, subject, email, created_at)
    VALUES (v_user_id, v_issuer, v_subject, NULL, now())
    ON CONFLICT (issuer, subject) DO NOTHING;

    SELECT ui.user_id
      INTO v_stored_user_id
      FROM user_identities ui
     WHERE ui.issuer = v_issuer
       AND ui.subject = v_subject;
    IF v_stored_user_id IS DISTINCT FROM v_user_id THEN
        RAISE EXCEPTION 'identity mapping for issuer % subject % resolved to user %, expected %',
            v_issuer, v_subject, COALESCE(v_stored_user_id, '<none>'), v_user_id;
    END IF;

    user_id := v_user_id;
    display_name := v_display_name;
    RETURN NEXT;
END
$$;

-- Legacy OIDC JIT provisioning, retained until the M3 membership cutover.
-- Lookup and insert use the same normalization helpers as the backfill and
-- runtime resolver, and only match `kind='user'` principals, so an issuer or
-- subject carrying ASCII space or trailing slashes cannot create a duplicate
-- viewer principal for an identity already normalized by this migration.
-- The active-only partial unique index allows disabled historical mappings
-- alongside an active one, so both lookups order active principals first and
-- then newest created_at/id for deterministic selection.
CREATE OR REPLACE FUNCTION runtide_oidc_principal(
    p_new_principal_id text,
    p_workspace_id text,
    p_identity_provider text,
    p_external_subject text,
    p_display_name text
)
RETURNS TABLE (
    principal_id text,
    display_name text,
    role text
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
DECLARE
    v_issuer text;
    v_subject text;
    v_principal_id text;
    v_workspace_id text;
    v_display_name text;
    v_disabled_at timestamptz;
    v_role text;
    v_inserted integer := 0;
    v_org_id text;
    v_effective_name text;
BEGIN
    v_issuer := runtide_normalize_oidc_issuer(p_identity_provider);
    v_subject := runtide_normalize_oidc_subject(p_external_subject);
    IF NOT EXISTS (SELECT 1 FROM workspaces WHERE id = p_workspace_id) THEN
        RETURN;
    END IF;
    v_effective_name := COALESCE(NULLIF(btrim(p_display_name), ''), v_subject);

    SELECT p.id, p.workspace_id, p.display_name, p.disabled_at
    INTO v_principal_id, v_workspace_id, v_display_name, v_disabled_at
    FROM principals p
    WHERE p.workspace_id = p_workspace_id
      AND p.kind = 'user'
      AND p.identity_provider = v_issuer
      AND p.external_subject = v_subject
    ORDER BY p.disabled_at NULLS FIRST, p.created_at DESC, p.id DESC
    LIMIT 1;

    IF v_principal_id IS NULL THEN
        SELECT w.organization_id INTO v_org_id FROM workspaces w WHERE w.id = p_workspace_id;
        INSERT INTO principals (
            id, organization_id, workspace_id, kind, display_name,
            identity_provider, external_subject
        )
        VALUES (
            p_new_principal_id, COALESCE(v_org_id, 'org_default'), p_workspace_id,
            'user', v_effective_name, v_issuer, v_subject
        )
        ON CONFLICT DO NOTHING;
        GET DIAGNOSTICS v_inserted = ROW_COUNT;

        SELECT p.id, p.workspace_id, p.display_name, p.disabled_at
        INTO v_principal_id, v_workspace_id, v_display_name, v_disabled_at
        FROM principals p
        WHERE p.workspace_id = p_workspace_id
          AND p.kind = 'user'
          AND p.identity_provider = v_issuer
          AND p.external_subject = v_subject
        ORDER BY p.disabled_at NULLS FIRST, p.created_at DESC, p.id DESC
        LIMIT 1;

        IF v_inserted = 1 AND v_principal_id IS NOT NULL
           AND v_workspace_id = p_workspace_id THEN
            INSERT INTO principal_roles (principal_id, workspace_id, role)
            VALUES (v_principal_id, p_workspace_id, 'viewer')
            ON CONFLICT ON CONSTRAINT principal_roles_pkey DO NOTHING;
        END IF;
    END IF;

    IF v_principal_id IS NULL
       OR v_disabled_at IS NOT NULL
       OR (v_workspace_id IS NOT NULL AND v_workspace_id <> p_workspace_id) THEN
        RETURN;
    END IF;

    SELECT r.role
    INTO v_role
    FROM principal_roles r
    WHERE r.principal_id = v_principal_id
      AND r.workspace_id = p_workspace_id
    ORDER BY runtide_role_rank(r.role) DESC
    LIMIT 1;

    IF v_role IS NULL THEN
        RETURN;
    END IF;

    principal_id := v_principal_id;
    display_name := v_display_name;
    role := v_role;
    RETURN NEXT;
END
$$;

-- Authorized current-workspace active member projection. The Workspace is
-- derived exclusively from the transaction/session RLS GUC and never accepted
-- from a caller argument.
CREATE OR REPLACE FUNCTION runtide_workspace_member_list()
RETURNS TABLE (
    user_id text,
    principal_id text,
    display_name text,
    email text,
    roles text[],
    status text,
    created_at timestamptz,
    joined_at timestamptz
)
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
DECLARE
    v_workspace_id text;
BEGIN
    v_workspace_id := current_setting('app.workspace_id', true);
    IF v_workspace_id IS NULL OR btrim(v_workspace_id, ' ') = '' THEN
        RAISE EXCEPTION 'workspace context is required' USING ERRCODE = '22023';
    END IF;

    RETURN QUERY
    SELECT m.user_id,
           m.principal_id,
           u.display_name,
           u.email,
           COALESCE(
               array_agg(pr.role ORDER BY runtide_role_rank(pr.role) DESC, pr.role ASC)
                   FILTER (WHERE pr.role IS NOT NULL),
               ARRAY[]::text[]
           ),
           'active'::text,
           m.created_at,
           m.joined_at
      FROM workspace_memberships m
      JOIN users u
        ON u.id = m.user_id
      JOIN principals p
        ON p.workspace_id = m.workspace_id
       AND p.id = m.principal_id
      LEFT JOIN principal_roles pr
        ON pr.workspace_id = m.workspace_id
       AND pr.principal_id = m.principal_id
     WHERE m.workspace_id = v_workspace_id
       AND m.removed_at IS NULL
       AND p.kind = 'user'
       AND p.disabled_at IS NULL
     GROUP BY m.user_id, m.principal_id, u.display_name, u.email,
              m.created_at, m.joined_at
     ORDER BY m.joined_at ASC, m.user_id ASC;
END
$$;

-- Transaction-local staging for legacy identity normalization and backfill.
CREATE TEMP TABLE _runtide_0054_identities (
    principal_id text PRIMARY KEY,
    workspace_id text NOT NULL,
    issuer text NOT NULL,
    subject text NOT NULL,
    display_name text NOT NULL,
    created_at timestamptz NOT NULL,
    disabled_at timestamptz,
    user_id text
);

CREATE TEMP TABLE _runtide_0054_users (
    issuer text NOT NULL,
    subject text NOT NULL,
    user_id text NOT NULL UNIQUE,
    display_name text NOT NULL,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (issuer, subject)
);

DO $$
DECLARE
    role_is_super boolean;
    role_bypass_rls boolean;
    can_bypass_rls boolean;
    offender text;
    v_row record;
    v_issuer text;
    v_subject text;
    v_changed integer := 0;
    v_duplicate text;
    v_collision text;
    v_mismatch bigint;
    v_upgraded integer := 0;
    v_issuer_list text;
    v_workspace record;
    v_canonical_id text;
    v_principal record;
    v_role_set text[];
    v_roles text;
BEGIN
    SELECT r.rolsuper, r.rolbypassrls
      INTO role_is_super, role_bypass_rls
      FROM pg_roles r
     WHERE r.rolname = current_user;
    can_bypass_rls := COALESCE(role_is_super, false) OR COALESCE(role_bypass_rls, false);

    IF NOT can_bypass_rls THEN
        EXECUTE 'ALTER TABLE principals NO FORCE ROW LEVEL SECURITY';
        EXECUTE 'ALTER TABLE principal_roles NO FORCE ROW LEVEL SECURITY';
    END IF;

    -- Validation before normalization/backfill: report offending rows loudly.
    SELECT string_agg(
               format('%s (workspace %s)', p.id, COALESCE(p.workspace_id, '<none>')),
               ', ' ORDER BY p.id
           )
      INTO offender
      FROM principals p
     WHERE p.kind <> 'user'
       AND (p.identity_provider IS NOT NULL OR p.external_subject IS NOT NULL);
    IF offender IS NOT NULL THEN
        RAISE EXCEPTION 'migration 0054: non-user principals must not carry OIDC identity mappings: %',
            offender;
    END IF;

    SELECT string_agg(
               format('%s (workspace %s)', p.id, COALESCE(p.workspace_id, '<none>')),
               ', ' ORDER BY p.id
           )
      INTO offender
      FROM principals p
     WHERE p.kind = 'user'
       AND (p.identity_provider IS NULL) <> (p.external_subject IS NULL);
    IF offender IS NOT NULL THEN
        RAISE EXCEPTION 'migration 0054: partially mapped kind=user principals are invalid: %',
            offender;
    END IF;

    SELECT string_agg(
               format('%s (workspace %s)', p.id, COALESCE(p.workspace_id, '<none>')),
               ', ' ORDER BY p.id
           )
      INTO offender
      FROM principals p
     WHERE p.kind = 'user'
       AND p.identity_provider IS NOT NULL
       AND p.workspace_id IS NULL;
    IF offender IS NOT NULL THEN
        RAISE EXCEPTION 'migration 0054: mapped kind=user principals require a workspace: %',
            offender;
    END IF;

    -- Normalize every mapped human identity and stage it for global dedup.
    FOR v_row IN
        SELECT p.id, p.workspace_id, p.identity_provider, p.external_subject,
               p.display_name, p.created_at, p.disabled_at
          FROM principals p
         WHERE p.kind = 'user'
           AND p.identity_provider IS NOT NULL
         ORDER BY p.id
    LOOP
        BEGIN
            v_issuer := runtide_normalize_oidc_issuer(v_row.identity_provider);
            v_subject := runtide_normalize_oidc_subject(v_row.external_subject);
        EXCEPTION WHEN OTHERS THEN
            RAISE EXCEPTION 'migration 0054: principal % in workspace % has an invalid OIDC identity mapping: %',
                v_row.id, v_row.workspace_id, SQLERRM;
        END;
        IF v_issuer IS DISTINCT FROM v_row.identity_provider
           OR v_subject IS DISTINCT FROM v_row.external_subject THEN
            v_changed := v_changed + 1;
        END IF;
        INSERT INTO _runtide_0054_identities (
            principal_id, workspace_id, issuer, subject,
            display_name, created_at, disabled_at
        )
        VALUES (
            v_row.id, v_row.workspace_id, v_issuer, v_subject,
            v_row.display_name, v_row.created_at, v_row.disabled_at
        );
    END LOOP;

    -- Fail loudly on same-workspace duplicates created by normalization.
    SELECT string_agg(
               format('workspace %s identity [%s] / [%s] principals (%s)',
                      workspace_id, issuer, subject,
                      array_to_string(principal_ids, ',')),
               '; ' ORDER BY workspace_id, issuer, subject
           )
      INTO v_duplicate
      FROM (
          SELECT workspace_id, issuer, subject,
                 array_agg(principal_id ORDER BY principal_id) AS principal_ids
            FROM _runtide_0054_identities
           GROUP BY workspace_id, issuer, subject
          HAVING count(*) > 1
      ) duplicates;
    IF v_duplicate IS NOT NULL THEN
        RAISE EXCEPTION 'migration 0054: normalized OIDC identity duplicates within a workspace: %',
            v_duplicate;
    END IF;

    -- Detect derived global user-id collisions between distinct identities.
    SELECT string_agg(
               format('user id %s derived from identities (%s)', derived_id, identities),
               '; ' ORDER BY derived_id
           )
      INTO v_collision
      FROM (
          SELECT runtide_derive_user_id(issuer, subject) AS derived_id,
                 string_agg(issuer || ' / ' || subject, ', ' ORDER BY issuer, subject) AS identities
            FROM (SELECT DISTINCT issuer, subject FROM _runtide_0054_identities) distinct_identities
           GROUP BY 1
          HAVING count(*) > 1
      ) collisions;
    IF v_collision IS NOT NULL THEN
        RAISE EXCEPTION 'migration 0054: derived global user id collision: %', v_collision;
    END IF;

    -- Persist normalized mappings on the retained human principals.
    UPDATE principals p
       SET identity_provider = b.issuer,
           external_subject = b.subject
      FROM _runtide_0054_identities b
     WHERE p.id = b.principal_id
       AND (p.identity_provider IS DISTINCT FROM b.issuer
            OR p.external_subject IS DISTINCT FROM b.subject);

    -- Legacy unmapped kind=user principals are not human logins: keep their
    -- identity, roles, keys, audit, and resource ownership as service accounts.
    UPDATE principals
       SET kind = 'service_account'
     WHERE kind = 'user'
       AND identity_provider IS NULL
       AND external_subject IS NULL;

    -- Deterministic global user metadata: created_at=MIN(principal.created_at),
    -- updated_at=MAX(principal.created_at), display_name from latest
    -- (created_at, id) principal, email NULL.
    INSERT INTO _runtide_0054_users (
        issuer, subject, user_id, display_name, created_at, updated_at
    )
    SELECT grouped.issuer,
           grouped.subject,
           runtide_derive_user_id(grouped.issuer, grouped.subject),
           latest.display_name,
           grouped.min_created_at,
           grouped.max_created_at
      FROM (
          SELECT issuer, subject,
                 MIN(created_at) AS min_created_at,
                 MAX(created_at) AS max_created_at
            FROM _runtide_0054_identities
           GROUP BY issuer, subject
      ) grouped
      JOIN LATERAL (
          SELECT b.display_name
            FROM _runtide_0054_identities b
           WHERE b.issuer = grouped.issuer
             AND b.subject = grouped.subject
           ORDER BY b.created_at DESC, b.principal_id DESC
           LIMIT 1
      ) latest ON true;

    INSERT INTO users (id, display_name, email, created_at, updated_at)
    SELECT user_id, display_name, NULL, created_at, updated_at
      FROM _runtide_0054_users;

    INSERT INTO user_identities (user_id, issuer, subject, email, created_at)
    SELECT user_id, issuer, subject, NULL, created_at
      FROM _runtide_0054_users;

    UPDATE _runtide_0054_identities b
       SET user_id = u.user_id
      FROM _runtide_0054_users u
     WHERE b.issuer = u.issuer
       AND b.subject = u.subject;

    SELECT string_agg(
               format('workspace %s user %s principals (%s)',
                      workspace_id, user_id,
                      array_to_string(principal_ids, ',')),
               '; '
           )
      INTO v_duplicate
      FROM (
          SELECT workspace_id, user_id,
                 array_agg(principal_id ORDER BY principal_id) AS principal_ids
            FROM _runtide_0054_identities
           GROUP BY workspace_id, user_id
          HAVING count(*) > 1
      ) duplicates;
    IF v_duplicate IS NOT NULL THEN
        RAISE EXCEPTION 'migration 0054: multiple human principals map to one workspace membership: %',
            v_duplicate;
    END IF;

    INSERT INTO workspace_memberships (
        workspace_id, user_id, principal_id, created_at, joined_at, removed_at
    )
    SELECT workspace_id, user_id, principal_id, created_at, created_at, disabled_at
      FROM _runtide_0054_identities;

    -- Upgrade legacy non-admin bootstrap Workspaces to the canonical owner
    -- service principal. Missing/disabled/abnormal canonical principals fail
    -- loudly; no canonical principal is created automatically.
    FOR v_workspace IN SELECT w.id FROM workspaces w ORDER BY w.id
    LOOP
        v_canonical_id := 'prin_' || md5('workspace:' || v_workspace.id);
        SELECT p.id, p.workspace_id, p.kind, p.disabled_at
          INTO v_principal
          FROM principals p
         WHERE p.id = v_canonical_id;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'migration 0054: workspace % is missing canonical service principal %',
                v_workspace.id, v_canonical_id;
        END IF;
        IF v_principal.workspace_id IS DISTINCT FROM v_workspace.id THEN
            RAISE EXCEPTION 'migration 0054: canonical service principal % for workspace % collides with workspace %',
                v_canonical_id, v_workspace.id, COALESCE(v_principal.workspace_id, '<none>');
        END IF;
        IF v_principal.kind <> 'service_account' THEN
            RAISE EXCEPTION 'migration 0054: canonical principal % for workspace % has kind % (expected service_account)',
                v_canonical_id, v_workspace.id, v_principal.kind;
        END IF;
        IF v_principal.disabled_at IS NOT NULL THEN
            RAISE EXCEPTION 'migration 0054: canonical service principal % for workspace % is disabled',
                v_canonical_id, v_workspace.id;
        END IF;

        SELECT array_agg(r.role ORDER BY r.role)
          INTO v_role_set
          FROM principal_roles r
         WHERE r.workspace_id = v_workspace.id
           AND r.principal_id = v_canonical_id;
        IF v_role_set IS NULL THEN
            RAISE EXCEPTION 'migration 0054: canonical service principal % for workspace % has no role (expected owner or developer)',
                v_canonical_id, v_workspace.id;
        END IF;
        IF 'owner' = ANY(v_role_set) THEN
            CONTINUE;
        END IF;
        IF v_role_set = ARRAY['developer']::text[] THEN
            INSERT INTO principal_roles (principal_id, workspace_id, role)
            VALUES (v_canonical_id, v_workspace.id, 'owner')
            ON CONFLICT (principal_id, workspace_id, role) DO NOTHING;
            v_upgraded := v_upgraded + 1;
        ELSE
            SELECT array_to_string(v_role_set, ',') INTO v_roles;
            RAISE EXCEPTION 'migration 0054: canonical service principal % for workspace % has abnormal role set (% expected only developer or an owner-containing set)',
                v_canonical_id, v_workspace.id, v_roles;
        END IF;
    END LOOP;

    -- Verification: every mapped human principal has consistent global identity
    -- and membership rows, and every workspace has an owner canonical service
    -- principal.
    SELECT count(*)
      INTO v_mismatch
      FROM _runtide_0054_identities b
      LEFT JOIN users u ON u.id = b.user_id
      LEFT JOIN user_identities ui
        ON ui.issuer = b.issuer AND ui.subject = b.subject
      LEFT JOIN workspace_memberships m
        ON m.workspace_id = b.workspace_id AND m.principal_id = b.principal_id
      LEFT JOIN principals p
        ON p.workspace_id = b.workspace_id AND p.id = b.principal_id
     WHERE u.id IS NULL
        OR ui.user_id IS DISTINCT FROM b.user_id
        OR m.user_id IS DISTINCT FROM b.user_id
        OR p.id IS NULL
        OR p.kind <> 'user'
        OR p.identity_provider IS DISTINCT FROM b.issuer
        OR p.external_subject IS DISTINCT FROM b.subject
        OR m.created_at IS DISTINCT FROM b.created_at
        OR m.joined_at IS DISTINCT FROM b.created_at
        OR m.removed_at IS DISTINCT FROM b.disabled_at;
    IF v_mismatch > 0 THEN
        RAISE EXCEPTION 'migration 0054: identity/membership backfill verification failed for % principal(s)',
            v_mismatch;
    END IF;

    SELECT count(*)
      INTO v_mismatch
      FROM principals p
     WHERE p.kind = 'user'
       AND NOT EXISTS (
           SELECT 1 FROM _runtide_0054_identities b
            WHERE b.principal_id = p.id
       );
    IF v_mismatch > 0 THEN
        RAISE EXCEPTION 'migration 0054: % kind=user principal(s) were not linked to global identity backfill',
            v_mismatch;
    END IF;

    SELECT count(*)
      INTO v_mismatch
      FROM workspace_memberships m
      LEFT JOIN principals p
        ON p.workspace_id = m.workspace_id AND p.id = m.principal_id
     WHERE p.id IS NULL OR p.kind <> 'user';
    IF v_mismatch > 0 THEN
        RAISE EXCEPTION 'migration 0054: % membership row(s) are not linked to a human principal',
            v_mismatch;
    END IF;

    IF (SELECT count(*) FROM users) <> (SELECT count(*) FROM _runtide_0054_users)
       OR (SELECT count(*) FROM user_identities) <> (SELECT count(*) FROM _runtide_0054_users)
       OR (SELECT count(*) FROM workspace_memberships)
            <> (SELECT count(*) FROM _runtide_0054_identities)
       OR (SELECT count(*) FROM principals WHERE kind = 'user')
            <> (SELECT count(*) FROM _runtide_0054_identities)
    THEN
        RAISE EXCEPTION 'migration 0054: global identity and membership backfill count verification failed';
    END IF;

    SELECT count(*)
      INTO v_mismatch
      FROM workspaces w
     WHERE NOT EXISTS (
         SELECT 1
           FROM principals p
           JOIN principal_roles r
             ON r.workspace_id = p.workspace_id
            AND r.principal_id = p.id
            AND r.role = 'owner'
          WHERE p.id = 'prin_' || md5('workspace:' || w.id)
            AND p.workspace_id = w.id
            AND p.kind = 'service_account'
            AND p.disabled_at IS NULL
     );
    IF v_mismatch > 0 THEN
        RAISE EXCEPTION 'migration 0054: canonical service principal owner verification failed for % workspace(s)',
            v_mismatch;
    END IF;

    -- Replace the all-rows human mapping uniqueness rule with an active-only
    -- partial unique index scoped to mapped kind=user principals, and add the
    -- exact identity-shape checks after validation/backfill.
    EXECUTE 'DROP INDEX IF EXISTS principals_workspace_idp_subject_uidx';
    EXECUTE 'CREATE UNIQUE INDEX principals_workspace_idp_subject_active_uidx '
        || 'ON principals (workspace_id, identity_provider, external_subject) '
        || 'WHERE kind = ''user'' AND identity_provider IS NOT NULL '
        || 'AND external_subject IS NOT NULL AND disabled_at IS NULL';
    EXECUTE 'ALTER TABLE principals '
        || 'ADD CONSTRAINT principals_identity_pair_check '
        || 'CHECK ((identity_provider IS NULL) = (external_subject IS NULL)), '
        || 'ADD CONSTRAINT principals_user_identity_mapping_check '
        || 'CHECK ((kind = ''user'') = '
        || '(identity_provider IS NOT NULL AND external_subject IS NOT NULL))';

    SELECT string_agg(issuer, ', ' ORDER BY issuer)
      INTO v_issuer_list
      FROM (
          SELECT DISTINCT issuer FROM _runtide_0054_identities
      ) issuers;
    IF v_issuer_list IS NULL THEN
        RAISE NOTICE 'migration 0054: no legacy mapped OIDC user identities found';
    ELSE
        RAISE NOTICE 'migration 0054: distinct normalized legacy OIDC issuer(s): %', v_issuer_list;
    END IF;
    IF v_changed > 0 THEN
        RAISE NOTICE 'migration 0054: normalized OIDC identity mappings for % principal(s)',
            v_changed;
    END IF;
    IF v_upgraded > 0 THEN
        RAISE NOTICE 'migration 0054: granted owner role to % canonical workspace service principal(s)',
            v_upgraded;
    END IF;

    IF NOT can_bypass_rls THEN
        EXECUTE 'ALTER TABLE principals FORCE ROW LEVEL SECURITY';
        EXECUTE 'ALTER TABLE principal_roles FORCE ROW LEVEL SECURITY';
    END IF;
END
$$;

DROP TABLE IF EXISTS pg_temp._runtide_0054_identities;
DROP TABLE IF EXISTS pg_temp._runtide_0054_users;

ALTER TABLE workspace_memberships ENABLE ROW LEVEL SECURITY;
ALTER TABLE workspace_memberships FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_memberships_workspace_isolation
    ON workspace_memberships
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

ALTER TABLE workspace_invitations ENABLE ROW LEVEL SECURITY;
ALTER TABLE workspace_invitations FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_invitations_workspace_isolation
    ON workspace_invitations
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

-- Global identity tables are accessible only through the narrow security-
-- definer functions; workspace-owned tables keep the existing application
-- role DML grant pattern.
REVOKE ALL ON TABLE users, user_identities FROM PUBLIC;

DO $$
DECLARE
    function_signature text;
    all_functions text[] := ARRAY[
        'runtide_has_ascii_control(text)',
        'runtide_normalize_oidc_issuer(text)',
        'runtide_normalize_oidc_subject(text)',
        'runtide_derive_user_id(text,text)',
        'runtide_identity_resolve(text,text,text)',
        'runtide_oidc_principal(text,text,text,text,text)',
        'runtide_workspace_member_list()'
    ];
    app_granted_functions text[] := ARRAY[
        'runtide_identity_resolve(text,text,text)',
        'runtide_oidc_principal(text,text,text,text,text)',
        'runtide_workspace_member_list()'
    ];
BEGIN
    FOREACH function_signature IN ARRAY all_functions LOOP
        EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', function_signature);
        EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', function_signature, current_user);
    END LOOP;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_app') THEN
        EXECUTE 'REVOKE ALL ON TABLE users, user_identities FROM runtide_app';
        EXECUTE 'GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE workspace_memberships, workspace_invitations TO runtide_app';
        FOREACH function_signature IN ARRAY all_functions LOOP
            EXECUTE format('REVOKE ALL ON FUNCTION %s FROM %I', function_signature, 'runtide_app');
        END LOOP;
        FOREACH function_signature IN ARRAY app_granted_functions LOOP
            EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', function_signature, 'runtide_app');
        END LOOP;
    END IF;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_bg') THEN
        EXECUTE 'REVOKE ALL ON TABLE users, user_identities FROM runtide_bg';
    END IF;
END
$$;
