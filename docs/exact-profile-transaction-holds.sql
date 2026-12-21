CREATE TABLE IF NOT EXISTS incident_quarantine.transaction_holds (
 trader_id uuid PRIMARY KEY, email text NOT NULL, reason text NOT NULL,
 enabled boolean NOT NULL DEFAULT true, created_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE incident_quarantine.transaction_holds ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON incident_quarantine.transaction_holds FROM PUBLIC,anon,authenticated;
GRANT USAGE ON SCHEMA incident_quarantine TO service_role;
GRANT SELECT ON incident_quarantine.transaction_holds TO service_role;
INSERT INTO incident_quarantine.transaction_holds(trader_id,email,reason)
SELECT id,lower(email),'20261221 confirmed fabricated Farm cohort'
FROM public.traders WHERE archive_reason='security_incident_20261221'
UNION ALL
SELECT t.id,lower(t.email),'20261221 linked false referral credits / repeated receipt submissions; reversible review hold'
FROM public.traders t WHERE t.created_at>='2026-12-21'
AND ((lower(t.email)='plainpaul109@gmail.com' AND EXISTS(
 SELECT 1 FROM public.np2_referral_profiles p JOIN public.np2_referral_commissions c ON c.profile_id=p.id
 WHERE p.trader_id=t.id::text AND p.code='PLAIN80' AND c.status='security_hold'))
 OR (lower(t.email)='8t7cv5lvki@euploading.com' AND t.name='Temp Buyer'
 AND EXISTS(SELECT 1 FROM public.challenge_purchases p WHERE p.trader_id=t.id AND p.affiliate_code='PLAIN80')))
ON CONFLICT(trader_id) DO NOTHING;
DO $$ BEGIN
 IF (SELECT count(*) FROM incident_quarantine.transaction_holds WHERE email IN ('plainpaul109@gmail.com','8t7cv5lvki@euploading.com'))<>2
 THEN RAISE EXCEPTION 'Exact follow-up identities could not be confirmed'; END IF;
END $$;
INSERT INTO incident_quarantine.records(incident,source_table,record_id,original_row)
SELECT '20261221-followup','challenge_purchases',p.id,to_jsonb(p) FROM public.challenge_purchases p
WHERE p.trader_id IN(SELECT trader_id FROM incident_quarantine.transaction_holds WHERE email IN('plainpaul109@gmail.com','8t7cv5lvki@euploading.com'))
UNION ALL SELECT '20261221-followup','payouts',p.id,to_jsonb(p) FROM public.payouts p
WHERE p.trader_id IN(SELECT trader_id FROM incident_quarantine.transaction_holds WHERE email IN('plainpaul109@gmail.com','8t7cv5lvki@euploading.com'))
UNION ALL SELECT '20261221-followup','trader_accounts',a.id,to_jsonb(a) FROM public.trader_accounts a
WHERE a.trader_id IN(SELECT trader_id FROM incident_quarantine.transaction_holds WHERE email IN('plainpaul109@gmail.com','8t7cv5lvki@euploading.com'))
UNION ALL SELECT '20261221-followup','np2_referral_profiles',p.id,to_jsonb(p) FROM public.np2_referral_profiles p
WHERE p.trader_id IN(SELECT trader_id::text FROM incident_quarantine.transaction_holds WHERE email IN('plainpaul109@gmail.com','8t7cv5lvki@euploading.com'))
ON CONFLICT DO NOTHING;
UPDATE public.payouts p SET status='security_hold',updated_at=now()
WHERE p.trader_id IN(SELECT trader_id FROM incident_quarantine.transaction_holds)
AND p.status IN('pending','approved','processing','payment_processing');
UPDATE public.challenge_purchases p SET status='security_hold',payment_status='security_hold',
excluded_from_revenue=true,updated_at=now(),
admin_note=concat_ws(E'\n',nullif(admin_note,''),'SECURITY HOLD: linked incident identity; no bank settlement confirmed. Original preserved privately.')
WHERE p.trader_id IN(SELECT trader_id FROM incident_quarantine.transaction_holds WHERE email IN('plainpaul109@gmail.com','8t7cv5lvki@euploading.com'));
UPDATE public.np2_referral_profiles p SET status='security_hold',updated_at=now()
WHERE p.trader_id IN(SELECT trader_id::text FROM incident_quarantine.transaction_holds);
CREATE OR REPLACE FUNCTION incident_quarantine.guard_transaction_holds()
RETURNS trigger LANGUAGE plpgsql SECURITY INVOKER SET search_path=pg_catalog AS $$
DECLARE doc jsonb:=to_jsonb(NEW); prior jsonb; tid text; em text; blocked boolean;
BEGIN
 tid:=CASE WHEN TG_TABLE_NAME='traders' THEN doc->>'id' ELSE coalesce(doc->>'trader_id',doc->>'referrer_trader_id') END;
 em:=lower(coalesce(doc->>'email',doc->>'partner_email',''));
 SELECT EXISTS(SELECT 1 FROM incident_quarantine.transaction_holds h WHERE h.enabled
 AND (h.trader_id::text=tid OR (em<>'' AND h.email=em))) INTO blocked;
 IF TG_TABLE_NAME='np2_referral_commissions' THEN
  blocked:=blocked OR EXISTS(SELECT 1 FROM public.np2_referral_profiles p
   JOIN incident_quarantine.transaction_holds h ON h.trader_id::text=p.trader_id
   WHERE h.enabled AND p.id::text=doc->>'profile_id');
 END IF;
 IF blocked AND TG_OP='INSERT' THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='This transaction is on security review. Contact NairaPips support.';
 END IF;
 IF blocked AND TG_OP='UPDATE' THEN
  prior:=to_jsonb(OLD);
  IF TG_TABLE_NAME IN('payouts','np2_referral_payout_requests','np2_referral_commissions')
   AND lower(coalesce(doc->>'status','')) IN('approved','paid','processing','payment_processing')
   AND (doc->>'status' IS DISTINCT FROM prior->>'status' OR doc->>'amount' IS DISTINCT FROM prior->>'amount'
    OR doc->>'commission_amount' IS DISTINCT FROM prior->>'commission_amount') THEN
   RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='This transaction is on security review. Contact NairaPips support.';
  END IF;
  IF TG_TABLE_NAME='challenge_purchases' AND
   (lower(coalesce(doc->>'payment_status','')) IN('approved','paid','confirmed')
    OR lower(coalesce(doc->>'status','')) LIKE 'approved%') THEN
   RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='This purchase is on security review. Contact NairaPips support.';
  END IF;
 END IF;
 RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION incident_quarantine.guard_transaction_holds() FROM PUBLIC,anon,authenticated;
GRANT EXECUTE ON FUNCTION incident_quarantine.guard_transaction_holds() TO service_role;
DO $$ DECLARE rel text; BEGIN
 FOREACH rel IN ARRAY ARRAY['challenge_purchases','payouts','np2_referral_payout_requests','np2_referral_commissions'] LOOP
  EXECUTE format('CREATE TRIGGER incident_transaction_hold BEFORE INSERT OR UPDATE ON public.%I FOR EACH ROW EXECUTE FUNCTION incident_quarantine.guard_transaction_holds()',rel);
 END LOOP;
END $$;
