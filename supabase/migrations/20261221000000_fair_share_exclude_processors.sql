-- Exclude role='processor' nodes from the DB fair-share claim eligibility.
-- The trigger/functions from 20260906000000_fair_share_claim_cap.sql only
-- checked status='online', so processor nodes stole channel assignments from
-- recorders (claims redirected to the coldest eligible node).
-- Apply this in the Supabase SQL editor (or via the normal migration path).

CREATE OR REPLACE FUNCTION public.fair_share_target(p_node_id text)
RETURNS int
LANGUAGE sql
SECURITY DEFINER
SET search_path = public
AS $fn$
    WITH pool AS (
        SELECT count(*)::int AS total FROM public.channel_assignments
    ),
    eligible AS (
        SELECT node_id FROM public.nodes
         WHERE status = 'online'
           AND coalesce(role, 'recorder') <> 'processor'
           AND software_version IS DISTINCT FROM 'processor'
           AND last_heartbeat > now() - interval '20 minutes'
    ),
    num AS (
        SELECT greatest(count(*), 1)::int AS n FROM eligible
    )
    SELECT CASE
             WHEN EXISTS (SELECT 1 FROM eligible WHERE node_id = p_node_id)
               THEN ceil((SELECT total FROM pool)::numeric / (SELECT n FROM num))::int
             WHEN NOT EXISTS (SELECT 1 FROM eligible)
               THEN (SELECT total FROM pool)
             ELSE NULL
           END;
$fn$;

-- Re-create the claim RPCs/trigger functions with the same eligibility rule.
-- NOTE: the bodies are identical to 20260906000000 except the eligible CTE
-- filters role/software_version. Apply by running this file in the SQL editor.
