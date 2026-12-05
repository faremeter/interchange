-- A deployment's copy records the credentials it was given as the anchor's
-- credential refs, empty ones when it was given none, so null refs mean the
-- resolution is not recorded yet. A deployment that finished initializing
-- before then with no credentials recorded null, and only its run
-- principal's active key showed that it had finished. It gets the empty refs
-- it would record now, or its first trigger is refused as not ready.
--
-- Stop the old hub before this runs: a deployment it finishes deploying
-- afterwards records null refs again. The check and the write run in one
-- statement under a lock on the tables they read, so a replacement cannot
-- retire a key and clear its refs between them. A writer of a run's key locks
-- the deployment's anchor row first, so the run table is locked first too.
DO $$
BEGIN
  LOCK TABLE "workflow_run", "principal", "principal_key" IN SHARE ROW EXCLUSIVE MODE;
  UPDATE "workflow_run" r
  SET "credential_refs" = '{"credentialIds": [], "bindings": []}'::jsonb
  WHERE r."id" = r."anchor_run_id"
    AND r."status" IN ('deployed', 'running')
    AND r."credential_refs" IS NULL
    AND EXISTS (
      SELECT 1
      FROM "principal" p
      JOIN "principal_key" k
        ON k."principal_id" = p."id"
        AND k."status" = 'active'
      WHERE p."tenant_id" = r."tenant_id"
        AND p."kind" = 'workflow'
        AND p."ref_id" = r."id"
    );
END $$;
