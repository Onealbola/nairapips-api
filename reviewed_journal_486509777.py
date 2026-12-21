"""One owner-reviewed missing-journal recovery; no general used-account bypass."""
import json,os
from pathlib import Path
from datetime import datetime,timezone
from decimal import Decimal

ACCOUNT='45994d5c-8ad8-40ba-af1f-3a9b31acd2c8'
LOGIN='486509777'
RULES_HASH='276b2a249e10cbc21500e0497cb62cb083195e118f6a6622fcfdac7865a9e3ff'
RELEASE='OWNER_REVIEWED_486509777_20261221'

def proposal(row,report,now=None):
    from equity_drawdown import spec,fingerprint,initial,evaluate,timestamp
    now=now or datetime.now(timezone.utc)
    # The public roster summary omits purchase_id/start_balance. The worker
    # assesses the full server-issued nested record, so use that SAME record.
    rules=row.get('drawdown_rules')
    if not isinstance(rules,dict):raise ValueError('Complete worker frozen risk record is required')
    if rules['account_id']!=ACCOUNT or rules['mt5_login']!=LOGIN or fingerprint(rules)!=RULES_HASH:raise ValueError('Account or purchased risk rules differ from the reviewed account')
    bound=dict(row)
    if row.get('account_size') is not None and Decimal(str(row['account_size']))!=Decimal(rules['capital']):raise ValueError('Roster capital conflicts with frozen risk rules')
    if not (bound.get('purchase_id') or bound.get('challenge_purchase_id')):bound['purchase_id']=rules['purchase_id']
    if not bound.get('start_balance'):bound['start_balance']=rules['capital']
    if fingerprint(spec(bound))!=RULES_HASH:raise ValueError('Roster summary conflicts with the full frozen risk record')
    if row.get('package_contract_id') or row.get('breached_at') or row.get('breach_at') or row.get('reset_consumed_at'):raise ValueError('Terminal or package account requires separate review')
    status=str(row.get('account_status') or row.get('status') or '').lower()
    if status!='assigned_active':raise ValueError('Current active assignment required')
    if row.get('monitoring_enabled',True) is not True:raise ValueError('Monitoring enrollment required')
    if str(report.get('login'))!=LOGIN or str(report.get('server','')).lower()!=str(row.get('mt5_server','')).lower():raise ValueError('Exact broker identity required')
    observed=timestamp(report['observed_at'])
    if not 0<=(now-observed).total_seconds()<=25:raise ValueError('A fresh isolated audit is required')
    for flag in ('audit_complete','full_ledger_reconciles','closed_history_replay_available','missing_floating_history_requires_review'):
        if report.get(flag) is not True:raise ValueError('Complete reviewed broker history required')
    if report.get('historical_floating_equity_available') is not False:raise ValueError('Historical floating-equity review flag must remain explicit')
    if report.get('closed_history_floor_breached') is not False or report.get('first_closed_history_breach') is not None:raise ValueError('Historical closed-balance crossing requires separate review')
    def n(key):
        value=Decimal(str(report.get(key)))
        if not value.is_finite():raise ValueError('Finite broker amounts required')
        return value
    if n('capital')!=Decimal('2500000') or n('funding_net')!=Decimal('2500000') or n('drawdown_limit_percent')!=10 or n('credit')!=0:raise ValueError('Funding or purchased risk limit changed')
    peak=n('highest_closed_balance')
    if peak<Decimal('2500000') or n('closed_balance_floor')!=peak*Decimal('.90'):raise ValueError('Verified watermark/floor mismatch')
    if abs(n('balance')-n('replayed_balance'))>Decimal('.01') or abs(n('balance')-n('full_balance_ledger'))>Decimal('.01') or abs(n('equity')-n('balance')-n('floating_profit'))>Decimal('.05'):raise ValueError('Broker balances do not reconcile')
    if n('equity')<=n('closed_balance_floor'):raise ValueError('Current equity is at or below its purchased floor; separate risk action required')
    state=initial(rules);state['highest_balance']=str(peak)
    state['reviewed_recovery']=dict(release=RELEASE,owner_authorized=True,missing_floating_history_requires_review=True,historical_floating_equity_available=False,history_gap_from=row.get('account_started_at') or row.get('created_at'),history_gap_until=report['observed_at'],audit_observed_at=report['observed_at'],original_floor='2250000',recovered_closed_peak=str(peak),past_floating_breach_clearance=False)
    return evaluate(rules,state,report['equity'],report['observed_at'],balance=report['balance'],peak_balance=peak)

def install_missing(worker,snapshot,report_path,latch_root=r'C:\NairaPips_DD_Fleet\state',now=None):
    from equity_drawdown import account_lock
    root=Path(latch_root)
    if not root.is_dir():raise ValueError('Breach latch directory unavailable')
    def check_latches():
        for file in root.glob('breach_latch_shard_*.json'):
            raw=file.read_text(encoding='utf-8-sig');json.loads(raw)
            if ACCOUNT in raw or LOGIN in raw:raise ValueError('Existing breach latch prevents recovery')
    check_latches()
    rows=json.loads(Path(snapshot).read_text(encoding='utf-8-sig')).get('accounts',[])
    found=[r for r in rows if str(r.get('mt5_login'))==LOGIN]
    if len(found)!=1:raise ValueError('Exact roster account is not unique')
    report=json.loads(Path(report_path).read_text(encoding='utf-8-sig'))
    state=proposal(found[0],report,now)
    directory=Path(os.environ.get('NP_EQUITY_DD_JOURNAL_DIR') or Path(worker).parent/'equity_dd_state')
    directory.mkdir(parents=True,exist_ok=True);target=directory/(ACCOUNT+'.json')
    with account_lock(target.with_suffix('.lock')):
        check_latches()
        if target.exists():raise ValueError('Existing journal found; no overwrite performed')
        # Publish a complete journal atomically; never expose a partial JSON file.
        temporary=target.with_suffix('.reviewed-'+__import__('uuid').uuid4().hex+'.tmp')
        try:
            with open(temporary,'x',encoding='utf-8') as stream:
                json.dump(state,stream,sort_keys=True);stream.flush();os.fsync(stream.fileno())
            # Hard-link creation fails if any other writer created the destination.
            os.link(temporary,target)
        finally:
            if temporary.exists():temporary.unlink()
    return dict(account_id=ACCOUNT,login=LOGIN,journal=str(target),highest_closed_balance=state['highest_balance'],floor=state['drawdown_floor'],historical_floating_review_required=True)
