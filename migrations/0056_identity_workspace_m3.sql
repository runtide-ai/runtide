-- SPDX-License-Identifier: Apache-2.0

-- Identity/workspace M3 cutover.
--
-- Reconciles mapped `kind='user'` principals created by the legacy OIDC JIT
-- helper after migration 0054 (which ran before those principals existed)
-- into deterministic global users, `user_identities`, and workspace
-- memberships, then drops and revokes `runtide_oidc_principal(text,text,text,
-- text,text)` so runtime OIDC resolution cannot provision Workspace or viewer
-- principals. Existing roles, API keys, audit rows, and resource ownership are
-- preserved; normalized identity, ownership, membership, and duplicate
-- conflicts fail loudly and roll back the migration transaction.
--
-- Migration role requirement: the reconciliation reads forced-RLS tables
-- (`principals`, `workspace_memberships`). The role must be the table owner
-- (or a member of the owner role), a superuser, or have BYPASSRLS. A non-bypass
-- owner temporarily disables FORCE ROW LEVEL SECURITY for this transaction and
-- restores it before commit; any failure rolls the whole transaction back.

DO $$
DECLARE
    role_is_super boolean;
    role_bypass_rls boolean;
    owns_identity_tables boolean;
BEGIN
    SELECT r.rolsuper, r.rolbypassrls
      INTO role_is_super, role_bypass_rls
      FROM pg_roles r
     WHERE r.rolname = current_user;
    IF COALESCE(role_is_super, false) OR COALESCE(role_bypass_rls, false) THEN
        RETURN;
    END IF;
    SELECT bool_and(pg_has_role(current_user, c.relowner, 'MEMBER'))
      INTO owns_identity_tables
      FROM pg_class c
     WHERE c.oid IN (
         to_regclass('principals'),
         to_regclass('workspace_memberships')
     );
    IF NOT COALESCE(owns_identity_tables, false) THEN
        RAISE EXCEPTION 'migration 0056 role % cannot read forced-RLS identity tables; run migrations as the table owner, a member of the owner role, or a BYPASSRLS/superuser role',
            current_user;
    END IF;
END
$$;

-- Transaction-local staging for post-0054 legacy JIT identity reconciliation.
CREATE TEMP TABLE _runtide_0056_identities (
    principal_id text PRIMARY KEY,
    workspace_id text NOT NULL,
    issuer text NOT NULL,
    subject text NOT NULL,
    display_name text NOT NULL,
    created_at timestamptz NOT NULL,
    disabled_at timestamptz,
    user_id text
);

CREATE TEMP TABLE _runtide_0056_user_meta (
    issuer text NOT NULL,
    subject text NOT NULL,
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
    v_identity record;
    v_user_id text;
    v_existing_display text;
    v_group record;
    v_membership_principal text;
    v_membership_removed timestamptz;
    v_principal text;
    v_created_at timestamptz;
    v_disabled_at timestamptz;
    v_conflict text;
BEGIN
    SELECT r.rolsuper, r.rolbypassrls
      INTO role_is_super, role_bypass_rls
      FROM pg_roles r
     WHERE r.rolname = current_user;
    can_bypass_rls := COALESCE(role_is_super, false) OR COALESCE(role_bypass_rls, false);

    IF NOT can_bypass_rls THEN
        EXECUTE 'ALTER TABLE principals NO FORCE ROW LEVEL SECURITY';
        EXECUTE 'ALTER TABLE workspace_memberships NO FORCE ROW LEVEL SECURITY';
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
        RAISE EXCEPTION 'migration 0056: non-user principals must not carry OIDC identity mappings: %',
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
        RAISE EXCEPTION 'migration 0056: partially mapped kind=user principals are invalid: %',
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
        RAISE EXCEPTION 'migration 0056: mapped kind=user principals require a workspace: %',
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
            RAISE EXCEPTION 'migration 0056: principal % in workspace % has an invalid OIDC identity mapping: %',
                v_row.id, v_row.workspace_id, SQLERRM;
        END;
        IF v_issuer IS DISTINCT FROM v_row.identity_provider
           OR v_subject IS DISTINCT FROM v_row.external_subject THEN
            v_changed := v_changed + 1;
        END IF;
        INSERT INTO _runtide_0056_identities (
            principal_id, workspace_id, issuer, subject,
            display_name, created_at, disabled_at
        )
        VALUES (
            v_row.id, v_row.workspace_id, v_issuer, v_subject,
            v_row.display_name, v_row.created_at, v_row.disabled_at
        );
    END LOOP;

    -- Fail loudly on multiple active principals normalized to one identity in
    -- a workspace. Disabled historical principals may coexist with the active
    -- principal after member removal/re-invitation.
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
            FROM _runtide_0056_identities
           WHERE disabled_at IS NULL
           GROUP BY workspace_id, issuer, subject
          HAVING count(*) > 1
      ) duplicates;
    IF v_duplicate IS NOT NULL THEN
        RAISE EXCEPTION 'migration 0056: normalized OIDC identity duplicates within a workspace: %',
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
            FROM (SELECT DISTINCT issuer, subject FROM _runtide_0056_identities) distinct_identities
           GROUP BY 1
          HAVING count(*) > 1
      ) collisions;
    IF v_collision IS NOT NULL THEN
        RAISE EXCEPTION 'migration 0056: derived global user id collision: %', v_collision;
    END IF;

    -- Persist normalized mappings on mapped human principals.
    UPDATE principals p
       SET identity_provider = b.issuer,
           external_subject = b.subject
      FROM _runtide_0056_identities b
     WHERE p.id = b.principal_id
       AND (p.identity_provider IS DISTINCT FROM b.issuer
            OR p.external_subject IS DISTINCT FROM b.subject);

    -- Deterministic global user metadata over all mapped principals for an
    -- identity: created_at=MIN(principal.created_at),
    -- updated_at=MAX(principal.created_at), display_name from latest
    -- (created_at, principal_id), email NULL.
    INSERT INTO _runtide_0056_user_meta (
        issuer, subject, display_name, created_at, updated_at
    )
    SELECT grouped.issuer,
           grouped.subject,
           latest.display_name,
           grouped.min_created_at,
           grouped.max_created_at
      FROM (
          SELECT issuer, subject,
                 MIN(created_at) AS min_created_at,
                 MAX(created_at) AS max_created_at
            FROM _runtide_0056_identities
           GROUP BY issuer, subject
      ) grouped
      JOIN LATERAL (
          SELECT b.display_name
            FROM _runtide_0056_identities b
           WHERE b.issuer = grouped.issuer
             AND b.subject = grouped.subject
           ORDER BY b.created_at DESC, b.principal_id DESC
           LIMIT 1
      ) latest ON true;

    -- Resolve or create one global user per normalized identity. Existing
    -- stored mappings are trusted; orphan/colliding derived ids fail loudly.
    FOR v_identity IN
        SELECT issuer, subject, display_name, created_at, updated_at
          FROM _runtide_0056_user_meta
         ORDER BY issuer, subject
    LOOP
        SELECT ui.user_id
          INTO v_user_id
          FROM user_identities ui
         WHERE ui.issuer = v_identity.issuer
           AND ui.subject = v_identity.subject;
        IF v_user_id IS NOT NULL THEN
            SELECT u.display_name
              INTO v_existing_display
              FROM users u
             WHERE u.id = v_user_id;
            IF v_existing_display IS NULL THEN
                RAISE EXCEPTION 'migration 0056: identity mapping for issuer % subject % references missing user %',
                    v_identity.issuer, v_identity.subject, v_user_id;
            END IF;
            UPDATE users u
               SET display_name = v_identity.display_name,
                   created_at = LEAST(u.created_at, v_identity.created_at),
                   updated_at = GREATEST(u.updated_at, v_identity.updated_at)
             WHERE u.id = v_user_id;
        ELSE
            v_user_id := runtide_derive_user_id(v_identity.issuer, v_identity.subject);
            IF EXISTS (SELECT 1 FROM users u WHERE u.id = v_user_id) THEN
                RAISE EXCEPTION 'migration 0056: derived global user id % for identity %/% collides with an existing user not owned by this identity',
                    v_user_id, v_identity.issuer, v_identity.subject;
            END IF;
            IF EXISTS (SELECT 1 FROM user_identities ui WHERE ui.user_id = v_user_id) THEN
                RAISE EXCEPTION 'migration 0056: derived global user id % for identity %/% is already owned by a different identity',
                    v_user_id, v_identity.issuer, v_identity.subject;
            END IF;
            INSERT INTO users (id, display_name, email, created_at, updated_at)
            VALUES (
                v_user_id, v_identity.display_name, NULL,
                v_identity.created_at, v_identity.updated_at
            );
            INSERT INTO user_identities (user_id, issuer, subject, email, created_at)
            VALUES (
                v_user_id, v_identity.issuer, v_identity.subject, NULL,
                v_identity.created_at
            );
        END IF;
        UPDATE _runtide_0056_identities b
           SET user_id = v_user_id
         WHERE b.issuer = v_identity.issuer
           AND b.subject = v_identity.subject;
    END LOOP;

    -- Link each (workspace, identity) to its deterministic membership without
    -- losing existing membership history or splitting one user into two.
    FOR v_group IN
        SELECT workspace_id,
               user_id,
               count(*) FILTER (WHERE disabled_at IS NULL) AS active_count,
               count(*) AS principal_count,
               (array_agg(principal_id ORDER BY created_at DESC, principal_id DESC)
                   FILTER (WHERE disabled_at IS NULL))[1] AS active_principal_id,
               (array_agg(principal_id ORDER BY created_at DESC, principal_id DESC))[1]
                   AS latest_principal_id,
               (array_agg(created_at ORDER BY created_at DESC, principal_id DESC))[1]
                   AS latest_created_at,
               (array_agg(disabled_at ORDER BY created_at DESC, principal_id DESC))[1]
                   AS latest_disabled_at
          FROM _runtide_0056_identities
         GROUP BY workspace_id, user_id
        ORDER BY workspace_id, user_id
    LOOP
        v_membership_principal := NULL;
        v_membership_removed := NULL;
        SELECT m.principal_id, m.removed_at
          INTO v_membership_principal, v_membership_removed
          FROM workspace_memberships m
         WHERE m.workspace_id = v_group.workspace_id
           AND m.user_id = v_group.user_id;
        IF FOUND THEN
            IF v_group.active_count > 0 THEN
                IF v_membership_principal IS DISTINCT FROM v_group.active_principal_id THEN
                    RAISE EXCEPTION 'migration 0056: active human principal % in workspace % conflicts with existing membership principal % for user %',
                        v_group.active_principal_id, v_group.workspace_id,
                        v_membership_principal, v_group.user_id;
                END IF;
                IF v_membership_removed IS NOT NULL THEN
                    RAISE EXCEPTION 'migration 0056: active human principal % in workspace % has a removed membership',
                        v_group.active_principal_id, v_group.workspace_id;
                END IF;
            END IF;
        ELSE
            IF v_group.active_count > 0 THEN
                v_principal := v_group.active_principal_id;
                v_created_at := v_group.latest_created_at;
                v_disabled_at := NULL;
            ELSIF v_group.principal_count = 1 THEN
                v_principal := v_group.latest_principal_id;
                v_created_at := v_group.latest_created_at;
                v_disabled_at := v_group.latest_disabled_at;
            ELSE
                RAISE EXCEPTION 'migration 0056: multiple disabled kind=user principals for user % in workspace % have no membership (principals: %)',
                    v_group.user_id, v_group.workspace_id,
                    (
                        SELECT string_agg(b.principal_id, ', ' ORDER BY b.principal_id)
                          FROM _runtide_0056_identities b
                         WHERE b.workspace_id = v_group.workspace_id
                           AND b.user_id = v_group.user_id
                    );
            END IF;

            SELECT format('%s/%s', m.workspace_id, m.user_id)
              INTO v_conflict
              FROM workspace_memberships m
             WHERE m.principal_id = v_principal
             LIMIT 1;
            IF v_conflict IS NOT NULL THEN
                RAISE EXCEPTION 'migration 0056: principal % in workspace % is already referenced by membership %',
                    v_principal, v_group.workspace_id, v_conflict;
            END IF;

            INSERT INTO workspace_memberships (
                workspace_id, user_id, principal_id, created_at, joined_at, removed_at
            )
            VALUES (
                v_group.workspace_id, v_group.user_id, v_principal,
                v_created_at, v_created_at, v_disabled_at
            );
        END IF;
    END LOOP;

    -- Verification: every mapped human principal has consistent global
    -- identity ownership and membership coverage.
    SELECT count(*)
      INTO v_mismatch
      FROM _runtide_0056_identities b
      LEFT JOIN users u ON u.id = b.user_id
      LEFT JOIN user_identities ui
        ON ui.issuer = b.issuer AND ui.subject = b.subject
      LEFT JOIN principals p
        ON p.workspace_id = b.workspace_id AND p.id = b.principal_id
      LEFT JOIN workspace_memberships m
        ON m.workspace_id = b.workspace_id AND m.principal_id = b.principal_id
     WHERE b.user_id IS NULL
        OR u.id IS NULL
        OR ui.user_id IS DISTINCT FROM b.user_id
        OR p.id IS NULL
        OR p.kind <> 'user'
        OR p.identity_provider IS DISTINCT FROM b.issuer
        OR p.external_subject IS DISTINCT FROM b.subject
        OR (m.principal_id IS NOT NULL AND m.user_id IS DISTINCT FROM b.user_id)
        OR (b.disabled_at IS NULL AND (m.principal_id IS NULL OR m.removed_at IS NOT NULL))
        OR (b.disabled_at IS NOT NULL AND m.principal_id IS NOT NULL AND m.removed_at IS NULL)
        OR (b.disabled_at IS NOT NULL
            AND NOT EXISTS (
                SELECT 1 FROM workspace_memberships um
                 WHERE um.workspace_id = b.workspace_id
                   AND um.user_id = b.user_id
            ));
    IF v_mismatch > 0 THEN
        RAISE EXCEPTION 'migration 0056: identity/membership reconciliation verification failed for % principal(s)',
            v_mismatch;
    END IF;

    SELECT count(*)
      INTO v_mismatch
      FROM principals p
     WHERE p.kind = 'user'
       AND NOT EXISTS (
           SELECT 1 FROM _runtide_0056_identities b
            WHERE b.principal_id = p.id
       );
    IF v_mismatch > 0 THEN
        RAISE EXCEPTION 'migration 0056: % kind=user principal(s) were not linked to global identity reconciliation',
            v_mismatch;
    END IF;

    SELECT count(*)
      INTO v_mismatch
      FROM workspace_memberships m
      LEFT JOIN principals p
        ON p.workspace_id = m.workspace_id AND p.id = m.principal_id
     WHERE p.id IS NULL OR p.kind <> 'user';
    IF v_mismatch > 0 THEN
        RAISE EXCEPTION 'migration 0056: % membership row(s) are not linked to a human principal',
            v_mismatch;
    END IF;

    IF v_changed > 0 THEN
        RAISE NOTICE 'migration 0056: normalized OIDC identity mappings for % principal(s)',
            v_changed;
    END IF;
    RAISE NOTICE 'migration 0056: reconciled % mapped human principal(s) and % workspace membership group(s)',
        (SELECT count(*) FROM _runtide_0056_identities),
        (SELECT count(*) FROM (
            SELECT 1 FROM _runtide_0056_identities GROUP BY workspace_id, user_id
        ) groups);

    IF NOT can_bypass_rls THEN
        EXECUTE 'ALTER TABLE principals FORCE ROW LEVEL SECURITY';
        EXECUTE 'ALTER TABLE workspace_memberships FORCE ROW LEVEL SECURITY';
    END IF;
END
$$;

DROP TABLE IF EXISTS pg_temp._runtide_0056_identities;
DROP TABLE IF EXISTS pg_temp._runtide_0056_user_meta;

-- Retire the legacy OIDC JIT provisioning helper. Dropping the function removes
-- all of its privileges (PUBLIC, application, and background roles); no
-- replacement under the old name is retained.
DO $$
DECLARE
    function_signature text := 'runtide_oidc_principal(text,text,text,text,text)';
BEGIN
    IF to_regprocedure(function_signature) IS NOT NULL THEN
        EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', function_signature);
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_app') THEN
            EXECUTE format('REVOKE ALL ON FUNCTION %s FROM %I', function_signature, 'runtide_app');
        END IF;
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_bg') THEN
            EXECUTE format('REVOKE ALL ON FUNCTION %s FROM %I', function_signature, 'runtide_bg');
        END IF;
        EXECUTE format('DROP FUNCTION %s', function_signature);
    END IF;
    IF to_regprocedure(function_signature) IS NOT NULL THEN
        RAISE EXCEPTION 'migration 0056: legacy OIDC JIT function % must not exist after cutover',
            function_signature;
    END IF;
END
$$;
