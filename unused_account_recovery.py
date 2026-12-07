"""Conservative missing-journal recovery for broker-proven unused risk accounts.

No trades, logins, rule edits, old journal writes or breach-latch changes.
"""
import json,os
from datetime import datetime,timezone
from decimal import Decimal
from pathlib import Path
RELEASE='NP_UNUSED_JOURNAL_20261207'

def money(value):
    if isinstance(value,bool):raise ValueError('Invalid broker amount')
    n=Decimal(str(value))
    if not n.is_finite():raise ValueError('Non-finite broker amount')
    return n

def coherent(info):
    try:
        b,e,p,c=(money(getattr(info,k)) for k in ('balance','equity','profit','credit'))
        return b>=0 and e>=0 and abs(e-b-p-c)<=Decimal('.01')
    except Exception:return False

def eligible_rules(rules):
    from balance_trailing import FORMULA
    static_daily = rules.get('drawdown_type') == 'STATIC' and money(rules.get('daily_drawdown',0)) > 0
    balance_trailing = rules.get('drawdown_type') == 'TRAILING' and rules.get('trailing_formula') == FORMULA
    if not (static_daily or balance_trailing):
        raise ValueError('Only proven unused static-daily or closed-balance-trailing accounts can recover')


def _prove_once(mt5,row):
    rules=row['drawdown_rules'];login=str(row['mt5_login']);capital=money(rules['capital'])
    eligible_rules(rules)
    if any(row.get(k) for k in ('breached_at','breach_at','reset_consumed_at')) or any(k in str(row.get('account_status') or row.get('status') or '').lower() for k in ('breach','archive','closed','passed','reset','locked')):raise ValueError('Terminal account cannot recover')
    def exact():
        a=mt5.account_info();t=mt5.terminal_info()
        if a is None or t is None or not t.connected or str(a.login)!=login or str(a.server).lower()!=str(row['mt5_server']).lower() or not coherent(a):raise ValueError('Fresh coherent broker identity required')
        if money(a.balance)!=capital or money(a.equity)!=capital or money(a.profit)!=0 or money(a.credit)!=0:raise ValueError('Unused account must have exact funded capital and no profit or credit')
    exact();at=datetime.now(timezone.utc)
    deals=mt5.history_deals_get(datetime(1970,1,1,tzinfo=timezone.utc),at)
    if not deals:raise ValueError('Complete funding history required')
    seen=set();total=Decimal(0)
    for d in deals:
        if d.ticket in seen or d.type not in (2,5):raise ValueError('Trading or unsupported history requires manual review')
        seen.add(d.ticket)
        if datetime.fromtimestamp(float(d.time_msc or d.time*1000)/1000,timezone.utc)>at:raise ValueError('Future broker deal')
        total+=sum((money(getattr(d,k,0)) for k in ('profit','commission','swap','fee')),Decimal(0))
    positions=mt5.positions_get();orders=mt5.orders_get()
    if positions:raise ValueError('Open positions prevent unused-account recovery: count='+str(len(positions)))
    if positions is None or orders is None or total!=capital:
        raise ValueError('Recovery proof incomplete: positions='+('unavailable' if positions is None else str(len(positions)))+', orders='+('unavailable' if orders is None else str(len(orders)))+', funding='+str(total)+', required='+str(capital))
    exact()
    return dict(release=RELEASE,verified_at=at.isoformat(),mt5_login=login,account_id=rules['account_id'],trader_id=rules['trader_id'],rules_hash=rules_hash(rules),capital=str(capital),balance=str(capital),equity=str(capital),profit='0',credit='0',positions=0,orders=len(orders),funding_tickets=sorted(str(x) for x in seen),funding_total=str(total),trading_deals=0)

def prove(mt5,row):
    import time
    for attempt in range(5):
        try:return _prove_once(mt5,row)
        except ValueError as exc:
            if attempt==4 or not (str(exc).startswith('Recovery proof incomplete:') or str(exc)=='Complete funding history required'):raise
            time.sleep(.25)


def install(g):
    g['_np_unused_recovery_release']=RELEASE
    previous=g['verified_live_info']
    def verified(login,server,password,row):
        info=previous(login,server,password,row)
        if info is not None and not coherent(info):
            g['log'](f'BROKER FINANCIAL SNAPSHOT INCOMPLETE MT5={login}; trying next credential | NO DD DECISION','WARNING')
            return None
        return info
    g['verified_live_info']=verified
    base=g['EquityDrawdownJournal']
    class GuardedJournal(base):
        def assess(self,row,equity,observed_at,*args,**kwargs):
            try:return self._assess(row,equity,observed_at,*args,**kwargs)
            except ValueError as exc:
                import time
                last=getattr(self,'_review_logged',{})
                login=str(row.get('mt5_login') or '')
                if time.monotonic()-last.get(login,-1000)>60:
                    g['log'](f'UNUSED JOURNAL REVIEW MT5={login}: {str(exc)[:180]} | NO RULE OR LATCH CHANGE','WARNING')
                    last[login]=time.monotonic();self._review_logged=last
                raise
        def _assess(self,row,equity,observed_at,*args,**kwargs):
            try:return super().assess(row,equity,observed_at,*args,**kwargs)
            except ValueError as exc:
                if str(exc)!='Existing account watermark must be recovered; it cannot be reset':raise
            from equity_drawdown import initial,account_lock
            rules=row['drawdown_rules'];path=self.directory/(rules['account_id']+'.json')
            if (money(equity)!=money(rules['capital']) or money(kwargs.get('balance'))!=money(rules['capital'])
                    or (money(rules.get('daily_drawdown',0))>0 and money(kwargs.get('daily_realised'))!=0)
                    or (rules.get('drawdown_type')=='TRAILING' and money(kwargs.get('peak_balance'))!=money(rules['capital']))):
                raise ValueError('Current assessment is not a coherent unused-account observation')
            proof=prove(g['mt5'],row)
            root=Path(os.environ.get('NAIRAPIPS_DD_LATCH_ROOT',r'C:\NairaPips_DD_Fleet\state'))
            if not root.is_dir():raise ValueError('Breach latch directory unavailable')
            for latch in root.glob('breach_latch_shard_*.json'):
                raw=latch.read_text(encoding='utf-8-sig');json.loads(raw)
                if str(row['mt5_login']) in raw or rules['account_id'] in raw:raise ValueError('Existing breach latch prevents recovery')
            seed=g.get('_np_unused_cloud_seed') or cloud_seed
            state=seed(g,row,proof)
            if state.get('rules_hash')!=rules_hash(rules) or state.get('breached') is not False:raise ValueError('Cloud journal is terminal or conflicts with purchased rules')
            with account_lock(path.with_suffix('.lock')):
                if not path.exists():
                    with open(path,'x',encoding='utf-8') as stream:
                        json.dump(state,stream,sort_keys=True);stream.flush();os.fsync(stream.fileno())
                    g['log'](f'PROVEN UNUSED JOURNAL RECOVERED MT5={row["mt5_login"]}; full broker history verified; no historical journal replaced','WARNING')
            return super().assess(row,equity,observed_at,*args,**kwargs)
    g['EquityDrawdownJournal']=GuardedJournal

def rules_hash(rules):
    from equity_drawdown import fingerprint
    return fingerprint(rules)

def cloud_seed(g,row,proof):
    import requests
    key=os.environ.get('NP_EQUITY_TRAILING_INGEST_KEY') or g.get('LIVE_STATE_KEY')
    if not key:raise ValueError('Authenticated collector key required')
    response=requests.post('https://nairapips-api.onrender.com/collector/unused-account-journal',headers={'X-NP-Trailing-Key':key},json={'account_id':row['drawdown_rules']['account_id'],'proof':proof},timeout=(3,10))
    response.raise_for_status()
    return response.json()['state']
