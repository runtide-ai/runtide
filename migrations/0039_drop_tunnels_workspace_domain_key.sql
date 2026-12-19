-- SPDX-License-Identifier: Apache-2.0

-- tunnels_workspace_domain_key is redundant with the global tunnels_domain_key
-- unique constraint; tunnel domains are server-generated random identifiers.
-- DROP CONSTRAINT takes a brief ACCESS EXCLUSIVE lock (metadata only); apply in
-- a low-traffic window. PostgreSQL has no CONCURRENTLY form for constraint drops.
ALTER TABLE tunnels
    DROP CONSTRAINT IF EXISTS tunnels_workspace_domain_key;
