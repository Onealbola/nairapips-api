SET lock_timeout='1s';
CREATE TABLE IF NOT EXISTS public.mt5_pool_used_login_history (
 mt5_login text PRIMARY KEY,
 first_recorded_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS public.mt5_pool_cleanup_history_state (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 ready boolean NOT NULL DEFAULT false
);
ALTER TABLE public.mt5_pool_used_login_history ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.mt5_pool_cleanup_history_state ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON public.mt5_pool_used_login_history,public.mt5_pool_cleanup_history_state FROM PUBLIC,anon,authenticated;
GRANT SELECT ON public.mt5_pool_used_login_history,public.mt5_pool_cleanup_history_state TO service_role;
INSERT INTO public.mt5_pool_cleanup_history_state(singleton,ready) VALUES(true,false) ON CONFLICT DO NOTHING;
CREATE OR REPLACE FUNCTION public.np_remember_monitored_mt5_login() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,public AS $fn$
BEGIN
 IF nullif(btrim(NEW.mt5_login),'') IS NOT NULL THEN
  INSERT INTO public.mt5_pool_used_login_history(mt5_login) VALUES(btrim(NEW.mt5_login)) ON CONFLICT DO NOTHING;
 END IF;
 RETURN NEW;
END;
$fn$;
REVOKE ALL ON FUNCTION public.np_remember_monitored_mt5_login() FROM PUBLIC,anon,authenticated;
DROP TRIGGER IF EXISTS np_remember_monitored_login ON public.monitoring_events;
CREATE TRIGGER np_remember_monitored_login AFTER INSERT OR UPDATE OF mt5_login ON public.monitoring_events FOR EACH ROW EXECUTE FUNCTION public.np_remember_monitored_mt5_login();
DROP TRIGGER IF EXISTS np_remember_monitored_login ON public.monitoring_snapshots;
CREATE TRIGGER np_remember_monitored_login AFTER INSERT OR UPDATE OF mt5_login ON public.monitoring_snapshots FOR EACH ROW EXECUTE FUNCTION public.np_remember_monitored_mt5_login();
