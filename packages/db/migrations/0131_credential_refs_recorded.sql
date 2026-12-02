-- A deployment's copy records the credentials it was given as the anchor's
-- credential refs, empty ones when it was given none, so null refs mean the
-- resolution is not recorded yet. A deployment that finished initializing
-- before then with no credentials recorded null, and only its run
-- principal's active key showed that it had finished. It gets the empty refs
-- it would record now, or its first trigger is refused as not ready.
--
-- Stop the old hub before this runs: a deployment it finishes deploying
-- afterwards records null refs again. A writer of a run's key holds the
-- deployment's anchor row lock, which takes ROW SHARE on the table. EXCLUSIVE
-- is the weakest mode that conflicts with ROW SHARE, so it keeps a replacement
-- from retiring a key and clearing its refs between the check and the write.
DO $$
BEGIN
  LOCK TABLE "workflow_run" IN EXCLUSIVE MODE;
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
