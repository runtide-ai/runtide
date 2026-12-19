-- SPDX-License-Identifier: Apache-2.0

-- Operations: per-workspace quotas and rate limiting, token usage and
-- cost accounting, and per-workspace model pricing.
--
-- Every table is additive with defaults; no existing column changes. All
-- tables enable and force row-level security with the same `app.workspace_id`
-- policy as migration 0014 so one workspace's pricing and limits cannot affect
-- another tenant's cost accounting.

CREATE TABLE workspace_limits (
    workspace_id text PRIMARY KEY REFERENCES workspaces (id) ON DELETE CASCADE,
    requests_per_minute integer CHECK (requests_per_minute IS NULL OR requests_per_minute >= 0),
    monthly_token_budget bigint CHECK (monthly_token_budget IS NULL OR monthly_token_budget >= 0),
    max_active_sessions integer CHECK (max_active_sessions IS NULL OR max_active_sessions >= 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE workspace_rate_windows (
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    window_start timestamptz NOT NULL,
    request_count integer NOT NULL DEFAULT 0,
    PRIMARY KEY (workspace_id, window_start)
);
CREATE INDEX workspace_rate_windows_start_idx
    ON workspace_rate_windows (window_start);

CREATE TABLE usage_ledger (
    id bigserial PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    session_id text NOT NULL,
    attempt_id text NOT NULL UNIQUE,
    provider_id text NOT NULL,
    model text NOT NULL,
    input_tokens bigint NOT NULL DEFAULT 0,
    output_tokens bigint NOT NULL DEFAULT 0,
    cache_read_input_tokens bigint NOT NULL DEFAULT 0,
    cache_creation_input_tokens bigint NOT NULL DEFAULT 0,
    cost_micros bigint NOT NULL DEFAULT 0,
    recorded_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX usage_ledger_workspace_recorded_idx
    ON usage_ledger (workspace_id, recorded_at DESC, id DESC);
CREATE INDEX usage_ledger_workspace_session_idx
    ON usage_ledger (workspace_id, session_id, recorded_at DESC, id DESC);
CREATE INDEX usage_ledger_workspace_model_idx
    ON usage_ledger (workspace_id, provider_id, model, recorded_at DESC);

CREATE TABLE model_prices (
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    provider_id text NOT NULL,
    model text NOT NULL,
    input_micros_per_million bigint NOT NULL DEFAULT 0
        CHECK (input_micros_per_million >= 0),
    output_micros_per_million bigint NOT NULL DEFAULT 0
        CHECK (output_micros_per_million >= 0),
    cache_read_micros_per_million bigint NOT NULL DEFAULT 0
        CHECK (cache_read_micros_per_million >= 0),
    cache_creation_micros_per_million bigint NOT NULL DEFAULT 0
        CHECK (cache_creation_micros_per_million >= 0),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, provider_id, model)
);

ALTER TABLE workspace_limits ENABLE ROW LEVEL SECURITY;
ALTER TABLE workspace_limits FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS workspace_limits_workspace_isolation ON workspace_limits;
CREATE POLICY workspace_limits_workspace_isolation ON workspace_limits
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

ALTER TABLE workspace_rate_windows ENABLE ROW LEVEL SECURITY;
ALTER TABLE workspace_rate_windows FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS workspace_rate_windows_workspace_isolation ON workspace_rate_windows;
CREATE POLICY workspace_rate_windows_workspace_isolation ON workspace_rate_windows
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

ALTER TABLE usage_ledger ENABLE ROW LEVEL SECURITY;
ALTER TABLE usage_ledger FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS usage_ledger_workspace_isolation ON usage_ledger;
CREATE POLICY usage_ledger_workspace_isolation ON usage_ledger
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

ALTER TABLE model_prices ENABLE ROW LEVEL SECURITY;
ALTER TABLE model_prices FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS model_prices_workspace_isolation ON model_prices;
CREATE POLICY model_prices_workspace_isolation ON model_prices
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));
