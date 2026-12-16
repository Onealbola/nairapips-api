-- Transactional regression checks: all fixtures live only in pg_temp.
CREATE TEMP TABLE mt5_pool_used_login_history(mt5_login text PRIMARY KEY);
CREATE TEMP TABLE mt5_pool_cleanup_history_state(singleton boolean PRIMARY KEY,ready boolean);
INSERT INTO pg_temp.mt5_pool_cleanup_history_state VALUES(true,false);
CREATE TEMP TABLE mt5_pool (id uuid PRIMARY KEY,mt5_login text,pool_class text,account_size numeric,created_at timestamptz,status text,assigned_trader_id uuid,trader_account_id uuid,assigned_at timestamptz,archived_at timestamptz,assigned_trader_name text,assigned_email text,archive_reason text);
CREATE TEMP TABLE trader_accounts (mt5_pool_id uuid,mt5_login text);
CREATE TEMP TABLE mt5_account_archives (mt5_login text);
CREATE TEMP TABLE challenge_purchases (mt5_login text);
CREATE TEMP TABLE traders (mt5_login text);
CREATE TEMP TABLE monitoring_events (mt5_login text);
CREATE TEMP TABLE monitoring_snapshots (mt5_login text);
CREATE TEMP TABLE np_package_pool_verifications (pool_id uuid);
CREATE TEMP TABLE mt5_pool_cleanup_log (pool_id uuid PRIMARY KEY,mt5_login text,pool_class text,account_size numeric,uploaded_at timestamptz);
CREATE OR REPLACE FUNCTION pg_temp.np_cleanup_stale_unused_mt5()
RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public
SET lock_timeout = '1s'
AS $cleanup$
DECLARE removed integer;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_temp.mt5_pool_cleanup_history_state WHERE singleton AND ready) THEN RETURN 0; END IF;
    -- Serialize against inventory claims AND history inserts. A busy database
    -- skips this run via the scheduler's short lock timeout; it never guesses.
    LOCK TABLE pg_temp.mt5_pool IN SHARE ROW EXCLUSIVE MODE;
    LOCK TABLE pg_temp.trader_accounts, pg_temp.mt5_account_archives,
        pg_temp.challenge_purchases, pg_temp.traders, pg_temp.np_package_pool_verifications IN SHARE MODE;
    WITH candidates AS (
        SELECT m.id FROM pg_temp.mt5_pool m
        WHERE m.created_at < now() - interval '4 days'
          AND lower(btrim(coalesce(m.status,''))) IN ('available','unused','new','ready','open','','stale')
          AND nullif(btrim(m.mt5_login),'') IS NOT NULL
          AND m.assigned_trader_id IS NULL AND m.trader_account_id IS NULL
          AND m.assigned_at IS NULL AND m.archived_at IS NULL
          AND nullif(btrim(m.assigned_trader_name),'') IS NULL
          AND nullif(btrim(m.assigned_email),'') IS NULL
          AND nullif(btrim(m.archive_reason),'') IS NULL
          AND NOT EXISTS (SELECT 1 FROM pg_temp.mt5_pool x WHERE x.id <> m.id AND btrim(x.mt5_login)=btrim(m.mt5_login))
          AND NOT EXISTS (SELECT 1 FROM pg_temp.trader_accounts a WHERE a.mt5_pool_id=m.id OR btrim(a.mt5_login)=btrim(m.mt5_login))
          AND NOT EXISTS (SELECT 1 FROM pg_temp.mt5_account_archives a WHERE btrim(a.mt5_login)=btrim(m.mt5_login))
          AND NOT EXISTS (SELECT 1 FROM pg_temp.challenge_purchases a WHERE btrim(a.mt5_login)=btrim(m.mt5_login))
          AND NOT EXISTS (SELECT 1 FROM pg_temp.traders a WHERE btrim(a.mt5_login)=btrim(m.mt5_login))
          AND NOT EXISTS (SELECT 1 FROM pg_temp.np_package_pool_verifications a WHERE a.pool_id=m.id)
          AND NOT EXISTS (SELECT 1 FROM pg_temp.mt5_pool_used_login_history a WHERE a.mt5_login=btrim(m.mt5_login))
        ORDER BY m.created_at, m.id LIMIT 100
    ), deleted AS (
        DELETE FROM pg_temp.mt5_pool m USING candidates c WHERE m.id=c.id
        RETURNING m.id,m.mt5_login,m.pool_class,m.account_size,m.created_at
    )
    INSERT INTO pg_temp.mt5_pool_cleanup_log(pool_id,mt5_login,pool_class,account_size,uploaded_at)
    SELECT id,mt5_login,pool_class,account_size,created_at FROM deleted;
    GET DIAGNOSTICS removed = ROW_COUNT;
    RETURN removed;
END;
$cleanup$;
INSERT INTO pg_temp.mt5_pool(id,mt5_login,created_at,status)
SELECT lpad(n::text,32,'0')::uuid,'test-'||n,now()-interval '8 days','available' FROM generate_series(1,20) n;
UPDATE pg_temp.mt5_pool SET created_at=now() WHERE mt5_login='test-2';
UPDATE pg_temp.mt5_pool SET assigned_trader_id=id WHERE mt5_login='test-3';
INSERT INTO pg_temp.trader_accounts VALUES (NULL,'test-4');
INSERT INTO pg_temp.mt5_account_archives VALUES ('test-5');
INSERT INTO pg_temp.traders VALUES ('test-6');
INSERT INTO pg_temp.challenge_purchases VALUES ('test-7');
INSERT INTO pg_temp.monitoring_events VALUES ('test-8');
INSERT INTO pg_temp.monitoring_snapshots VALUES ('test-9');
INSERT INTO pg_temp.np_package_pool_verifications SELECT id FROM pg_temp.mt5_pool WHERE mt5_login='test-10';
UPDATE pg_temp.mt5_pool SET mt5_login='duplicate' WHERE mt5_login IN ('test-11','test-12');
UPDATE pg_temp.mt5_pool SET assigned_email='fixture@example.invalid' WHERE mt5_login='test-13';
UPDATE pg_temp.mt5_pool SET archived_at=now() WHERE mt5_login='test-14';
UPDATE pg_temp.mt5_pool SET created_at=NULL WHERE mt5_login='test-15';
UPDATE pg_temp.mt5_pool SET mt5_login='' WHERE mt5_login='test-16';
UPDATE pg_temp.mt5_pool SET status='assigned' WHERE mt5_login='test-17';
UPDATE pg_temp.mt5_pool SET status='stale' WHERE mt5_login='test-18';
INSERT INTO pg_temp.trader_accounts SELECT id,NULL FROM pg_temp.mt5_pool WHERE mt5_login='test-19';
UPDATE pg_temp.mt5_pool SET created_at=now()-interval '4 days' WHERE mt5_login='test-20';
INSERT INTO pg_temp.mt5_pool_used_login_history SELECT mt5_login FROM pg_temp.monitoring_events UNION SELECT mt5_login FROM pg_temp.monitoring_snapshots;
DO $ready$ BEGIN IF pg_temp.np_cleanup_stale_unused_mt5()<>0 THEN RAISE EXCEPTION 'Not-ready cleanup must be blocked'; END IF; END; $ready$;
UPDATE pg_temp.mt5_pool_cleanup_history_state SET ready=true;
DO $assert$
BEGIN
 IF pg_temp.np_cleanup_stale_unused_mt5() <> 2 THEN RAISE EXCEPTION 'Expected only stale unused fixture rows 1 and 18 removed'; END IF;
 IF (SELECT count(*) FROM pg_temp.mt5_pool) <> 18 THEN RAISE EXCEPTION 'Protected fixtures changed'; END IF;
 IF (SELECT array_agg(mt5_login ORDER BY mt5_login) FROM pg_temp.mt5_pool_cleanup_log) <> ARRAY['test-1','test-18'] THEN RAISE EXCEPTION 'Wrong removal audit'; END IF;
 IF pg_temp.np_cleanup_stale_unused_mt5() <> 0 THEN RAISE EXCEPTION 'Cleanup not idempotent'; END IF;
END;
$assert$;

-- Remove only unused inventory outside the existing four-day freshness window.
CREATE TABLE IF NOT EXISTS public.mt5_pool_cleanup_log (
    pool_id uuid PRIMARY KEY,
    mt5_login text NOT NULL,
    pool_class text,
    account_size numeric,
    uploaded_at timestamptz NOT NULL,
    removed_at timestamptz NOT NULL DEFAULT now(),
    reason text NOT NULL DEFAULT 'unused_inventory_older_than_4_days'
);
ALTER TABLE public.mt5_pool_cleanup_log ALTER COLUMN reason SET DEFAULT 'unused_inventory_older_than_4_days';
ALTER TABLE public.mt5_pool_cleanup_log ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON public.mt5_pool_cleanup_log FROM anon, authenticated;
GRANT SELECT ON public.mt5_pool_cleanup_log TO service_role;

CREATE OR REPLACE FUNCTION public.np_cleanup_stale_unused_mt5()
RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public
SET lock_timeout = '1s'
AS $cleanup$
DECLARE removed integer;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM public.mt5_pool_cleanup_history_state WHERE singleton AND ready) THEN RETURN 0; END IF;
    -- Serialize against inventory claims AND history inserts. A busy database
    -- skips this run via the scheduler's short lock timeout; it never guesses.
    LOCK TABLE public.mt5_pool IN SHARE ROW EXCLUSIVE MODE;
    LOCK TABLE public.trader_accounts, public.mt5_account_archives,
        public.challenge_purchases, public.traders, public.np_package_pool_verifications IN SHARE MODE;
    WITH candidates AS (
        SELECT m.id FROM public.mt5_pool m
        WHERE m.created_at < now() - interval '4 days'
          AND lower(btrim(coalesce(m.status,''))) IN ('available','unused','new','ready','open','','stale')
          AND nullif(btrim(m.mt5_login),'') IS NOT NULL
          AND m.assigned_trader_id IS NULL AND m.trader_account_id IS NULL
          AND m.assigned_at IS NULL AND m.archived_at IS NULL
          AND nullif(btrim(m.assigned_trader_name),'') IS NULL
          AND nullif(btrim(m.assigned_email),'') IS NULL
          AND nullif(btrim(m.archive_reason),'') IS NULL
          AND NOT EXISTS (SELECT 1 FROM public.mt5_pool x WHERE x.id <> m.id AND btrim(x.mt5_login)=btrim(m.mt5_login))
          AND NOT EXISTS (SELECT 1 FROM public.trader_accounts a WHERE a.mt5_pool_id=m.id OR btrim(a.mt5_login)=btrim(m.mt5_login))
          AND NOT EXISTS (SELECT 1 FROM public.mt5_account_archives a WHERE btrim(a.mt5_login)=btrim(m.mt5_login))
          AND NOT EXISTS (SELECT 1 FROM public.challenge_purchases a WHERE btrim(a.mt5_login)=btrim(m.mt5_login))
          AND NOT EXISTS (SELECT 1 FROM public.traders a WHERE btrim(a.mt5_login)=btrim(m.mt5_login))
          AND NOT EXISTS (SELECT 1 FROM public.np_package_pool_verifications a WHERE a.pool_id=m.id)
          AND NOT EXISTS (SELECT 1 FROM public.mt5_pool_used_login_history a WHERE a.mt5_login=btrim(m.mt5_login))
        ORDER BY m.created_at, m.id LIMIT 100
    ), deleted AS (
        DELETE FROM public.mt5_pool m USING candidates c WHERE m.id=c.id
        RETURNING m.id,m.mt5_login,m.pool_class,m.account_size,m.created_at
    )
    INSERT INTO public.mt5_pool_cleanup_log(pool_id,mt5_login,pool_class,account_size,uploaded_at)
    SELECT id,mt5_login,pool_class,account_size,created_at FROM deleted;
    GET DIAGNOSTICS removed = ROW_COUNT;
    RETURN removed;
END;
$cleanup$;
REVOKE ALL ON FUNCTION public.np_cleanup_stale_unused_mt5() FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.np_cleanup_stale_unused_mt5() TO service_role;

CREATE EXTENSION IF NOT EXISTS pg_cron;
SELECT cron.schedule('nairapips-stale-unused-mt5-cleanup', '*/5 * * * *',
    $$SET lock_timeout='1s'; SET statement_timeout='15s'; SELECT public.np_cleanup_stale_unused_mt5();$$);
