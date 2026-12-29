-- SPDX-License-Identifier: Apache-2.0
-- Keep OIDC subjects exact-match: leading/trailing ASCII spaces are part of
-- the issuer-defined subject and must never merge distinct identities.
-- Whitespace-only and ASCII-control subjects remain invalid.

CREATE OR REPLACE FUNCTION runtide_normalize_oidc_subject(p_value text)
RETURNS text
LANGUAGE plpgsql
IMMUTABLE
SET search_path = public, pg_temp
AS $$
BEGIN
    IF p_value IS NULL THEN
        RAISE EXCEPTION 'OIDC subject is required' USING ERRCODE = '22023';
    END IF;
    IF runtide_has_ascii_control(p_value) THEN
        RAISE EXCEPTION 'OIDC subject must not contain ASCII control characters'
            USING ERRCODE = '22023';
    END IF;
    IF btrim(p_value, ' ') = '' THEN
        RAISE EXCEPTION 'OIDC subject must not be empty' USING ERRCODE = '22023';
    END IF;
    RETURN p_value;
END
$$;
