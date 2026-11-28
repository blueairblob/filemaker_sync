-- Agent registration keys: admin-issued, stored hashed, listed and revoked via RPC.
--
-- picaloco_agent activation keys live in rat.agent_licenses (originally created by
-- picaloco_web/supabase_agent_licenses.sql). This file (1) carries that table definition
-- verbatim so a fresh database works, (2) adds hash/audit columns, and (3) adds admin-only
-- functions. The plaintext key is returned ONCE by issue_agent_key and never stored: only
-- key_hash = sha256(lower(btrim(key))) hex. Rows issued the old way keep their plain `key`.
-- The table stays closed to anon/authenticated; service_role (Vercel agent endpoints) keeps
-- SELECT/UPDATE.
--
-- Requires add_volunteer_tables.sql (rat.is_admin()). Idempotent. Apply to live by the user,
-- never by agents; validated by tests/test_agent_keys_schema.py on a throwaway postgres.

BEGIN;

CREATE TABLE IF NOT EXISTS rat.agent_licenses (
  id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  key           uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
  label         text,
  revoked       boolean NOT NULL DEFAULT false,
  created_at    timestamptz NOT NULL DEFAULT now(),
  last_used_at  timestamptz
);

ALTER TABLE rat.agent_licenses ALTER COLUMN key DROP NOT NULL;
ALTER TABLE rat.agent_licenses ALTER COLUMN key DROP DEFAULT;
ALTER TABLE rat.agent_licenses ADD COLUMN IF NOT EXISTS key_hash   text;
ALTER TABLE rat.agent_licenses ADD COLUMN IF NOT EXISTS issued_by  uuid;
ALTER TABLE rat.agent_licenses ADD COLUMN IF NOT EXISTS revoked_by uuid;
ALTER TABLE rat.agent_licenses ADD COLUMN IF NOT EXISTS revoked_at timestamptz;
CREATE UNIQUE INDEX IF NOT EXISTS agent_licenses_key_hash_key
  ON rat.agent_licenses (key_hash);

REVOKE ALL ON rat.agent_licenses FROM PUBLIC, anon, authenticated;
GRANT SELECT, UPDATE ON rat.agent_licenses TO service_role;

CREATE OR REPLACE FUNCTION rat.issue_agent_key(p_label text)
RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path = ''
AS $$
DECLARE
  v_label text := btrim(p_label);
  v_key   text := gen_random_uuid()::text;
BEGIN
  IF NOT rat.is_admin() THEN
    RAISE EXCEPTION 'not a data fixes admin' USING ERRCODE = '42501';
  END IF;
  IF v_label IS NULL OR char_length(v_label) NOT BETWEEN 1 AND 80 THEN
    RAISE EXCEPTION 'label must be 1-80 characters' USING ERRCODE = '22023';
  END IF;
  INSERT INTO rat.agent_licenses (key, key_hash, label, issued_by)
  VALUES (NULL,
          encode(sha256(convert_to(lower(btrim(v_key)), 'UTF8')), 'hex'),
          v_label, auth.uid());
  RETURN v_key;
END;
$$;

CREATE OR REPLACE FUNCTION rat.revoke_agent_key(p_id uuid)
RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = ''
AS $$
BEGIN
  IF NOT rat.is_admin() THEN
    RAISE EXCEPTION 'not a data fixes admin' USING ERRCODE = '42501';
  END IF;
  -- Revoking again keeps the first revocation's who/when.
  UPDATE rat.agent_licenses l
     SET revoked    = true,
         revoked_at = COALESCE(l.revoked_at, now()),
         revoked_by = COALESCE(l.revoked_by, auth.uid())
   WHERE l.id = p_id;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'no such key' USING ERRCODE = 'P0002';
  END IF;
END;
$$;

CREATE OR REPLACE FUNCTION rat.agent_keys()
RETURNS TABLE (id uuid, label text, created_at timestamptz, issued_by_email text,
               last_used_at timestamptz, revoked boolean, revoked_at timestamptz)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = ''
AS $$
BEGIN
  IF NOT rat.is_admin() THEN
    RAISE EXCEPTION 'not a data fixes admin' USING ERRCODE = '42501';
  END IF;
  RETURN QUERY
    SELECT l.id, l.label, l.created_at, u.email::text, l.last_used_at, l.revoked, l.revoked_at
      FROM rat.agent_licenses l
      LEFT JOIN auth.users u ON u.id = l.issued_by
     ORDER BY l.created_at DESC, l.id;
END;
$$;

REVOKE EXECUTE ON FUNCTION rat.issue_agent_key(text), rat.revoke_agent_key(uuid),
  rat.agent_keys() FROM PUBLIC, anon;
GRANT EXECUTE ON FUNCTION rat.issue_agent_key(text), rat.revoke_agent_key(uuid),
  rat.agent_keys() TO authenticated;

COMMIT;
