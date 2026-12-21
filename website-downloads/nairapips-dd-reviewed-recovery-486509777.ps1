param([string]$Login='486509777',[ValidateRange(1,4)][int]$Shard=3,[switch]$Apply)
if (-not $Apply -or $Login -ne '486509777') { throw 'This owner-reviewed recovery is restricted to MT5 486509777 and requires -Apply.' }
$ErrorActionPreference='Stop'
if ($Login -notmatch '^\d+$') { throw 'A numeric MT5 login is required.' }
$workers=@(Get-CimInstance Win32_Process | Where-Object { $_.Name -match '^python(w)?\.exe$' -and ([string]$_.CommandLine).Contains('DD_POLICE_V3_20_CLEAN_LIVE_STATE_TELEMETRY_20261008.py') -and ([string]$_.CommandLine) -match ('--shard\s+'+$Shard+'(?:\s|$)') })
if ($workers.Count -ne 1) { throw 'Exactly one production worker must match. Nothing was changed.' }
$worker=$workers[0]
$paths=@([regex]::Matches([string]$worker.CommandLine,'"([^"\r\n]+\.py)"|([A-Za-z]:\\[^\s"]+\.py)') | ForEach-Object {if ($_.Groups[1].Success) {$_.Groups[1].Value} else {$_.Groups[2].Value}} | Where-Object {(Split-Path -Leaf $_) -eq 'DD_POLICE_V3_20_CLEAN_LIVE_STATE_TELEMETRY_20261008.py'})
if ($paths.Count -ne 1) { throw 'Exact worker source path unavailable.' }
$arg=[regex]::Match([string]$worker.CommandLine,'--terminal-path\s+(?:"([^"]+)"|(\S+))')
if (-not $arg.Success) { throw 'Exact production terminal path unavailable.' }
$terminal=if ($arg.Groups[1].Success) {$arg.Groups[1].Value} else {$arg.Groups[2].Value}
$live=@(Get-CimInstance Win32_Process -Filter "Name='terminal64.exe'" | Where-Object {$_.ExecutablePath -eq $terminal})
if ($live.Count -ne 1) { throw 'Existing production terminal is not unique; no diagnostic started.' }
if ((Get-PSDrive C).Free -lt 600MB) { throw 'At least 600 MB free space is required for a separate diagnostic terminal.' }
if ((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory -lt 300000) { throw 'Not enough spare memory for a diagnostic terminal; production was left unchanged.' }
$auditRoot=Join-Path 'C:\NairaPips_DD_Fleet' ('audit-'+[guid]::NewGuid())
New-Item -ItemType Directory -Path $auditRoot | Out-Null
& icacls.exe $auditRoot /inheritance:r /grant:r '*S-1-5-32-544:(OI)(CI)F' '*S-1-5-18:(OI)(CI)F' | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Could not protect the diagnostic directory. No broker connection started.' }
$auditExe=Join-Path $auditRoot 'terminal64.exe'
$code=@'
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
'@
$probe=Join-Path $env:TEMP ('NP-Isolated-Audit-'+[guid]::NewGuid()+'.py')
$output=Join-Path ([Environment]::GetFolderPath('Desktop')) ('NairaPips-Isolated-Audit-'+$Login+'.json')
[IO.File]::WriteAllText($probe,$code,(New-Object Text.UTF8Encoding($false)))
try {
    & $worker.ExecutablePath $probe $paths[0] $terminal $auditRoot 'C:\NairaPips_DD_Fleet\state\monitorable_accounts_snapshot.json' $Login $output
    if ($LASTEXITCODE -ne 0) { throw 'Diagnostic report was not completed. Send the visible result.' }
} finally {
    # This exact path was newly generated above. Never stop a production terminal or worker.
    Get-CimInstance Win32_Process -Filter "Name='terminal64.exe'" | Where-Object {$_.ExecutablePath -eq $auditExe} | ForEach-Object {
        $same=Get-CimInstance Win32_Process -Filter ('ProcessId='+$_.ProcessId)
        if ($same -and $same.ExecutablePath -eq $auditExe -and $same.CreationDate -eq $_.CreationDate) { Stop-Process -Id $same.ProcessId -Force }
    }
}


$recoveryCode=@'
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

if __name__=='__main__':
    import sys
    sys.path.insert(0,str(Path(sys.argv[1]).parent))
    try:print(json.dumps(install_missing(*sys.argv[1:]),indent=2),flush=True)
    except Exception as exc:
        print('Reviewed recovery not completed: '+(str(exc) if isinstance(exc,ValueError) else type(exc).__name__),flush=True)
        sys.exit(1)
'@
$recoveryScript=Join-Path $auditRoot 'reviewed_recover.py'
[IO.File]::WriteAllText($recoveryScript,$recoveryCode,(New-Object Text.UTF8Encoding($false)))
& $worker.ExecutablePath $recoveryScript $paths[0] 'C:\NairaPips_DD_Fleet\state\monitorable_accounts_snapshot.json' $output
if ($LASTEXITCODE -ne 0) { throw 'Journal recovery was not confirmed. Send the visible result; do not delete any state.' }
Write-Host 'Reviewed missing journal created for MT5 486509777 only. Existing workers remain running.'
Write-Host 'Past floating-equity gap remains flagged for review. No trading commands were sent by this script.'
