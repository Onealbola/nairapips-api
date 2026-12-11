"""Read-only broker ledger audit in a separate, EA-free portable terminal."""
import json,sys,time,shutil
from pathlib import Path
from datetime import datetime,timezone
from decimal import Decimal


def coherent(a):
    try:
        b,e,p,c=(Decimal(str(getattr(a,k))) for k in ('balance','equity','profit','credit'))
        return all(x.is_finite() for x in (b,e,p,c)) and abs(e-b-p-c)<=Decimal('.05')
    except Exception:return False


def exact(a,row):
    return a is not None and str(a.login)==str(row['mt5_login']) and str(a.server).lower()==str(row['mt5_server']).lower() and coherent(a)


def ledger_summary(deals,balance):
    if deals is None:raise ValueError('Full broker history unavailable')
    seen=set();total=Decimal(0);trades=0;funding=Decimal(0)
    for d in deals:
        if d.ticket in seen:raise ValueError('Duplicate broker history ticket')
        seen.add(d.ticket)
        net=sum((Decimal(str(getattr(d,k,0) or 0)) for k in ('profit','commission','swap','fee')),Decimal(0))
        if not net.is_finite():raise ValueError('Non-finite broker history amount')
        if d.type!=3:total+=net
        if d.type in (0,1):trades+=1
        elif d.type!=3:funding+=net
    return dict(full_history_deals=len(deals),executed_trading_deals=trades,funding_net=str(funding),full_balance_ledger=str(total),full_ledger_reconciles=abs(total-Decimal(str(balance)))<=Decimal('.01'),historical_floating_equity_available=False)


def credentials(row):
    candidates=[]
    for role,names in [('investor',('mt5_investor_password','investor_password','investor')),('master',('mt5_master_password','master_password','mt5_password'))]:
        value=next((row[k] for k in names if row.get(k)),None)
        if value and value not in [p for _,p in candidates]:candidates.append((role,value))
    if not candidates:raise ValueError('No saved broker credential in the exact local roster row')
    return candidates


def replay_closed_history(deals,capital,limit):
    """Diagnostic only: never turn incomplete floating history into clearance."""
    capital,limit=Decimal(str(capital)),Decimal(str(limit))
    if not capital.is_finite() or capital<=0 or not limit.is_finite() or not 0<limit<100:
        raise ValueError('Exact purchased capital and drawdown limit required')
    if deals is None:raise ValueError('Full broker history unavailable')
    seen=set();events=[]
    for d in deals:
        if d.ticket in seen:raise ValueError('Duplicate broker history ticket')
        seen.add(d.ticket)
        at=getattr(d,'time_msc',None)
        if not isinstance(at,int) or at<=0:raise ValueError('Broker deal ordering unavailable')
        net=sum((Decimal(str(getattr(d,k,0) or 0)) for k in ('profit','commission','swap','fee')),Decimal(0))
        if not net.is_finite():raise ValueError('Non-finite broker history amount')
        events.append((at,int(d.ticket),int(d.type),net))
    events.sort();balance=Decimal(0);peak=capital;funded=False;first=None
    for at,ticket,kind,net in events:
        if kind==3:
            if net:raise ValueError('Credit history requires separate review')
            continue
        if not funded:
            if kind!=2 or net!=capital:raise ValueError('Initial broker funding does not match purchased capital')
            balance=net;funded=True;continue
        if kind not in (0,1):raise ValueError('Additional balance adjustments require separate review')
        balance+=net;peak=max(peak,balance);floor=peak*(1-limit/100)
        if balance<=floor and first is None:first=dict(ticket=ticket,time_msc=at,balance=str(balance),floor=str(floor))
    if not funded:raise ValueError('Initial broker funding unavailable')
    return dict(closed_history_replay_available=True,replayed_balance=str(balance),highest_closed_balance=str(peak),closed_balance_floor=str(peak*(1-limit/100)),drawdown_limit_percent=str(limit),closed_history_floor_breached=first is not None,first_closed_history_breach=first,missing_floating_history_requires_review=True)


def main():
    import MetaTrader5 as mt5
    worker,production,audit_root,snapshot,login,output=map(str,sys.argv[1:])
    root=Path(audit_root)
    if not root.is_dir() or any(root.iterdir()):raise ValueError('Diagnostic directory must be new and empty')
    rows=json.loads(Path(snapshot).read_text(encoding='utf-8-sig')).get('accounts',[])
    matches=[r for r in rows if str(r.get('mt5_login'))==login]
    if len(matches)!=1:raise ValueError('Exact account must be unique in the current roster')
    row=matches[0];source=Path(production)
    if source.name.lower()!='terminal64.exe' or not source.is_file():raise ValueError('Confirmed production terminal binary required')
    # Read the server-address directory only. No login or history queries on a production terminal.
    if not mt5.initialize(path=production,timeout=5000):raise ValueError('Could not attach briefly to existing terminal for server addresses')
    try:
        terminal=mt5.terminal_info()
        data=Path(terminal.data_path) if terminal is not None else None
    finally:mt5.shutdown()
    shutil.copy2(source,root/'terminal64.exe')
    for library in source.parent.glob('*.dll'):shutil.copy2(library,root/library.name)
    (root/'config').mkdir()
    (root/'config'/'common.ini').write_text('[Experts]\nEnabled=0\nAllowLiveTrading=0\n',encoding='utf-8')
    # Never copy accounts, credentials, EAs, profiles, production journals or caches.
    if data is not None:
        server_file=data/'config'/'servers.dat'
        if server_file.is_file():shutil.copy2(server_file,root/'config'/'servers.dat')
    sys.path.insert(0,str(Path(worker).parent))
    from plan_risk_controls import broker_daily_realised,daily_percent,frozen_terms
    report=None;best_report=None
    try:
        for role,password in credentials(row):
            print('Diagnostic-only '+role+' connection; production workers remain running.',flush=True)
            if not mt5.initialize(path=str(root/'terminal64.exe'),login=int(login),password=password,server=str(row['mt5_server']),timeout=20000,portable=True):
                print('Diagnostic connection unavailable; broker error code: '+str(mt5.last_error()[0]),flush=True)
                mt5.shutdown();continue
            deadline=time.monotonic()+45
            while time.monotonic()<deadline:
                before=mt5.account_info()
                if not exact(before,row):time.sleep(.25);continue
                observed=datetime.now(timezone.utc)
                try:
                    try:daily=broker_daily_realised(mt5,row,observed.isoformat());daily_error=None
                    except ValueError as exc:daily=None;daily_error=str(exc)[:180]
                    deals=mt5.history_deals_get(datetime(1970,1,1,tzinfo=timezone.utc),observed)
                    positions=mt5.positions_get();orders=mt5.orders_get();after=mt5.account_info()
                    if not exact(after,row) or abs(float(after.balance)-float(before.balance))>.01:time.sleep(.25);continue
                    summary=ledger_summary(deals,after.balance)
                    candidate=dict(login=login,server=after.server,observed_at=observed.isoformat(),capital=row.get('start_balance') or row.get('account_size'),balance=after.balance,equity=after.equity,floating_profit=after.profit,credit=after.credit,daily_percent=str(daily_percent(row)),daily_realised=str(daily) if daily is not None else None,daily_reader_error=daily_error,open_positions=None if positions is None else len(positions),pending_orders=None if orders is None else len(orders),**summary)
                    try:
                        if (frozen_terms(row) or {}).get('trailing_formula')!='highest_closed_balance_percent':raise ValueError('Closed-balance replay does not match purchased formula')
                        replay=replay_closed_history(deals,candidate['capital'],row.get('dd_limit_percent'))
                        if abs(Decimal(replay['replayed_balance'])-Decimal(str(after.balance)))>Decimal('.01'):raise ValueError('Replayed broker ledger does not reconcile')
                        candidate.update(replay,current_equity_floor_breached=Decimal(str(after.equity))<=Decimal(replay['closed_balance_floor']))
                    except (ValueError,TypeError,ArithmeticError):candidate.update(closed_history_replay_available=False,closed_history_replay_error='Broker history or purchased limit requires review',missing_floating_history_requires_review=True)
                    candidate['audit_complete']=bool(summary['full_ledger_reconciles'] and daily is not None and positions is not None and orders is not None)
                    best_report=candidate
                    if candidate['audit_complete']:report=candidate;break
                    time.sleep(.5)
                except (ValueError,TypeError):time.sleep(.5)
            if report is not None:break
            mt5.shutdown()
        if report is None:report=best_report
        if report is None:raise ValueError('No coherent broker ledger was obtained in the diagnostic session')
    finally:mt5.shutdown()
    Path(output).write_text(json.dumps(report,indent=2),encoding='utf-8')
    print(json.dumps(report,indent=2),flush=True)
    print('Report saved: '+output,flush=True)
    print('No trades, production logins, rules, journals or account statuses were changed.',flush=True)


if __name__=='__main__':
    try:main()
    except Exception as exc:
        # Saved credentials never appear in error output or process arguments.
        detail=str(exc) if isinstance(exc,ValueError) else type(exc).__name__
        print('Read-only audit did not complete: '+detail,flush=True)
        sys.exit(1)
