"""Read-only purchase outcomes plus independent cash totals by actual payment date."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from collections import defaultdict
from decimal import Decimal, InvalidOperation

TZ = ZoneInfo("Africa/Lagos")
OUTCOMES = {
    "awaiting_account": "Awaiting first account",
    "no_recorded_result": "Challenge: no pass or breach recorded",
    "passed_not_funded": "Passed a phase, not funded yet",
    "failed_before_funded": "Breached before reaching funded",
    "funded_no_payout": "Funded: no payout, no funded breach recorded",
    "funded_breached_no_payout": "Funded: breached without collecting payout",
    "paid_no_funded_breach": "Collected payout: no funded breach recorded",
    "paid_and_funded_breached": "Collected payout and had a funded breach",
    "needs_review": "Records need review",
}


def outcome_for(row):
    # Exclusive historical result, not a guess at whether trading is active.
    if row["collected_payout"] and not row["funded"]:
        return "needs_review"
    if row["funded"]:
        if row["collected_payout"]:
            return "paid_and_funded_breached" if row["funded_breached"] else "paid_no_funded_breach"
        return "funded_breached_no_payout" if row["funded_breached"] else "funded_no_payout"
    if row["breached"]:
        return "failed_before_funded"
    if row["passed"]:
        return "passed_not_funded"
    return "no_recorded_result" if row["assigned"] else "awaiting_account"


def recorded_sale_amount(purchase):
    for key in ('final_fee','amount_paid','payment_amount','amount','challenge_fee','plan_fee','fee','amount_due','price'):
        value=purchase.get(key)
        if value is None or value=='':
            continue
        try:
            number=Decimal(str(value))
            if not number.is_finite() or number<0:
                raise ValueError('Invalid recorded sale fee')
            return float(number.quantize(Decimal('0.01')))
        except (InvalidOperation,TypeError):
            raise ValueError('Invalid recorded sale fee')
    return None


def sale_day(p):
    for key in ("created_at", "payment_submitted_at", "payment_date", "date", "paid_at", "payment_confirmed_at", "approved_at"):
        value = p.get(key)
        if value:
            try:
                parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=TZ)
                return parsed.astimezone(TZ).date().isoformat()
            except (ValueError, TypeError):
                continue
    return None

def _recorded_time(value):
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=TZ)
    except (ValueError, TypeError):
        return None


def _paid_then_breached_closed(journey, paid_times):
    """Exact purchase journey, recorded chronology, and terminal account state."""
    journey_paid_times = [when for account in journey for when in paid_times.get(
        (str(account.get("id") or ""), str(account.get("trader_id") or "")), [])]
    for account in journey:
        stage = str(account.get("stage") or account.get("phase") or "").lower()
        state = " ".join(str(account.get(key) or "").lower() for key in ("status", "account_status", "lifecycle_state"))
        breached = _recorded_time(account.get("breached_at") or account.get("breach_at"))
        if "funded" not in stage or not breached:
            continue
        terminal = any(word in state for word in ("breached", "closed", "archived"))
        if not terminal:
            continue
        closed = _recorded_time(account.get("closed_at"))
        if closed and closed < breached:
            continue
        if any(when < breached for when in journey_paid_times):
            return True
    return False


CURRENT_OPEN = {'assigned_active','active','current_active','phase1_active','phase2_active','funded_active',
                'live','funded','approved_active','profit_protected','payout_pending',
                'approved_payout_pending','payment_processing','funded_profit_cap_reached'}


def current_accounts(purchase, journey, paid_accounts):
    """Public display fields for the exact accounts used in current-stage counts."""
    if purchase.get('lifecycle_state') == 'funded_cycles_completed':
        return []
    result=[]
    for account in journey:
        if str(account.get('trader_id') or '') != str(purchase.get('trader_id') or ''):
            continue
        state=str(account.get('account_status') or account.get('status') or '').strip().lower()
        stage=str(account.get('stage') or account.get('phase') or '').lower().replace('_','').replace(' ','')
        if state not in CURRENT_OPEN or not account.get('mt5_login'):
            continue
        if any(account.get(key) for key in ('archived_at','closed_at','breached_at','breach_at')):
            continue
        if stage in {'phase1','phase2'} and account.get('passed_at'):
            continue
        if str(account.get('id')) in paid_accounts:
            continue
        if stage in {'phase1','phase2','funded'}:
            result.append({'id':str(account.get('id') or ''),'mt5_login':str(account['mt5_login']),'stage':stage,'status':state})
    return result


def current_position(purchase, journey, paid_accounts):
    if purchase.get('lifecycle_state') == 'funded_cycles_completed':
        return 'closed'
    stages={a['stage'] for a in current_accounts(purchase,journey,paid_accounts)}
    if len(stages)>1:
        return 'review_required'
    return next(iter(stages)) if stages else 'no_open_account'


def excluded_record(row):
    return any(row.get(key) is True or str(row.get(key) or '').strip().lower() in {'true','1'} for key in ('mark_as_test','excluded_from_revenue'))


def paid_amount(row):
    # The finance ledger's recorded disbursement takes precedence; explicit zero is valid.
    for key in ('amount','payout_amount','profit_share_amount','available_payout'):
        value=row.get(key)
        if value is not None and value!='':
            try:
                result=Decimal(str(value))
            except (InvalidOperation,ValueError,TypeError):
                raise ValueError('Invalid paid payout amount')
            if not result.is_finite() or result<0:raise ValueError('Invalid paid payout amount')
            return result
    raise ValueError('Paid payout amount is missing')


def build_cash_flow(payouts, start, end, now):
    records=[];seen=set();undated=0
    for payout in payouts:
        identity=str(payout.get('id') or '')
        if not identity or identity in seen or excluded_record(payout) or str(payout.get('status') or '').strip().lower()!='paid':continue
        seen.add(identity);value=paid_amount(payout);when=_recorded_time(payout.get('paid_at'))
        if not when:undated+=1
        records.append(dict(id=identity,trader_id=str(payout.get('trader_id') or ''),trader_name=str(payout.get('trader_name') or ''),
            trader_account_id=str(payout.get('trader_account_id') or payout.get('account_id') or ''),
            mt5_login=str(payout.get('mt5_login') or ''),amount=float(value),paid_at=payout.get('paid_at'),
            paid_date=when.astimezone(TZ).date().isoformat() if when else None))
    def total(rows):
        return dict(payout_amount=float(sum((Decimal(str(row['amount'])) for row in rows),Decimal('0')).quantize(Decimal('0.01'))),
            paid_payout_count=len(rows),paid_traders=len({row['trader_id'] for row in rows if row['trader_id']}),records=rows)
    day=now.astimezone(TZ).date().isoformat()
    return dict(timezone='Africa/Lagos',today=dict(day=day,**total([row for row in records if row['paid_date']==day])),
        period=dict(**{'from':start,'to':end},**total([row for row in records if (not start and not end) or row['paid_date'] and (not start or row['paid_date']>=start) and (not end or row['paid_date']<=end)])),
        all_time=total(records),undated_paid_records=undated)


def build_report(purchases, accounts, start, end, payouts=None, now=None):
    for value in (start, end):
        if value:
            datetime.strptime(value, "%Y-%m-%d")
    if start and end and start > end:
        raise ValueError("Start date must be on or before end date")
    generated=now or datetime.now(TZ)
    cash_flow=build_cash_flow(payouts or [],start,end,generated)
    linked = defaultdict(list)
    from assignment_corrections import voided
    accounts = [a for a in accounts if not voided(a)]
    by_id = {str(a.get("id")): a for a in accounts if a.get("id")}
    children = defaultdict(list)
    for a in accounts:
        source = str(a.get("source_account_id") or a.get("reset_source_account_id") or a.get("replaces_trader_account_id") or "")
        if source:
            children[source].append(a)
        pid = str(a.get("purchase_id") or a.get("challenge_purchase_id") or "")
        if pid:
            linked[pid].append(a)
    paid_by_account = defaultdict(list)
    paid_times = defaultdict(list)
    paid_seen = set()
    unlinked_paid = 0
    for payout in payouts or []:
        payout_id = str(payout.get("id") or "")
        if not payout_id or payout_id in paid_seen:
            continue
        paid_seen.add(payout_id)
        if excluded_record(payout) or str(payout.get("status") or "").strip().lower() != "paid":
            continue
        account_id = str(payout.get("trader_account_id") or payout.get("account_id") or "")
        account = by_id.get(account_id)
        if not account or str(payout.get("trader_id") or "") != str(account.get("trader_id") or ""):
            unlinked_paid += 1
            continue
        amount = paid_amount(payout)
        paid_by_account[account_id].append((payout_id, amount))
        paid_when = _recorded_time(payout.get("paid_at"))
        if paid_when:
            paid_times[(account_id, str(payout.get("trader_id") or ""))].append(paid_when)
    paid_accounts={str(p.get('trader_account_id') or p.get('account_id')) for p in payouts or []
                   if (str(p.get('status') or '').lower()=='paid' or p.get('paid_at'))
                   and not excluded_record(p) and str(p.get('trader_id') or '')==str(by_id.get(str(p.get('trader_account_id') or p.get('account_id')),{}).get('trader_id') or '')}
    rows, seen, undated = [], set(), 0
    revenue_rows = []
    for p in purchases:
        pid = str(p.get("id") or "")
        if not pid or pid in seen or excluded_record(p):
            continue
        seen.add(pid)
        status = str(p.get("status") or "").lower()
        payment = str(p.get("payment_status") or "").lower()
        if status in ("rejected", "cancelled", "canceled") or payment in ("rejected", "refunded"):
            continue
        if payment not in ("approved", "paid") and status not in ("approved", "approved_active", "assigned", "completed", "approved_waiting_mt5"):
            continue
        kind = str(p.get("purchase_type") or p.get("type") or "").lower()
        is_reset = "reset" in kind or "[NP_RESET_REQUEST" in str(p.get("admin_note") or "")
        day = sale_day(p)
        if not day:
            undated += 1
            continue
        if (start and day < start) or (end and day > end):
            continue
        revenue_rows.append(dict(id=pid, trader_id=str(p.get('trader_id') or ''),
            trader_name=p.get('trader_name') or p.get('name') or '', plan=p.get('plan_name') or '',
            sale_date=day, kind='reset' if is_reset else 'new_purchase', amount=recorded_sale_amount(p)))
        if is_reset:
            continue
        journey = [a for a in linked.get(pid, []) if str(a.get("trader_id") or "")==str(p.get("trader_id") or "")]
        mirror = by_id.get(str(p.get("trader_account_id") or ""))
        if mirror and mirror not in journey and str(mirror.get("trader_id") or "") == str(p.get("trader_id") or "") and not (mirror.get("purchase_id") and str(mirror["purchase_id"]) != pid):
            journey.append(mirror)
        # Exact source links only. Names, emails and broker logins never merge sales.
        ids = {str(a.get("id")) for a in journey}
        queue = list(ids)
        while queue:
            for a in children.get(queue.pop(), []):
                aid = str(a.get("id") or "")
                if not aid or aid in ids or str(a.get("trader_id") or "") != str(p.get("trader_id") or ""):
                    continue
                other = str(a.get("purchase_id") or "")
                if other and other != pid:
                    continue
                journey.append(a); ids.add(aid); queue.append(aid)
        breached = passed = funded = funded_breached = False
        phase1_breached = phase2_breached = False
        for a in journey:
            stage = str(a.get("stage") or a.get("phase") or "").lower().replace("_", "").replace(" ", "")
            state = " ".join(str(a.get(k) or "").lower() for k in ("status", "account_status", "lifecycle_state"))
            account_breached = bool(a.get("breached_at") or a.get("breach_at") or "breach" in state)
            if str(a.get('trader_id') or '') == str(p.get('trader_id') or ''):
                phase1_breached |= account_breached and stage == 'phase1'
                phase2_breached |= account_breached and stage == 'phase2'
            breached |= account_breached
            funded_breached |= account_breached and "funded" in stage
            issued = bool(a.get("mt5_login"))
            funded |= issued and "funded" in stage
            passed |= bool(a.get("passed_at") or "passed" in state or (issued and ("phase2" in stage or "funded" in stage)))
        paid_records = {paid_id: amount for aid in ids for paid_id, amount in paid_by_account.get(aid, [])}
        payout_amount = float(sum(paid_records.values(), Decimal("0")).quantize(Decimal("0.01")))
        position = current_position(p, journey, paid_accounts)
        # Each stage is a purchase-wide historical flag: multiple breached
        # accounts in the same stage count once, and funded breaches stay out.
        stage_breaches = dict(phase1_breached=phase1_breached, phase2_breached=phase2_breached)
        rows.append({"sale_amount":recorded_sale_amount(p),"trader_id":str(p.get("trader_id") or ""),"trader_name":str(p.get("trader_name") or ""),"email":str(p.get("email") or ""),"current_accounts":current_accounts(p,journey,paid_accounts),"current_position":position,"still_phase1":position=="phase1","still_funded":position=="funded","purchase_id": pid, "sale_date": day, "plan": str(p.get("plan_name") or p.get("plan") or "Unspecified"), "account_size": p.get("account_size") or 0, "mt5_login": str(p.get("mt5_login") or (journey[0].get("mt5_login") if journey else "") or ""), "breached": breached, "passed": passed, "funded": funded, "funded_breached": funded_breached, "collected_payout": bool(paid_records), "paid_then_breached_closed": _paid_then_breached_closed(journey, paid_times) if paid_records else False, "paid_payout_count": len(paid_records), "payout_amount": payout_amount, "assigned": any(a.get("mt5_login") for a in journey)})
        rows[-1].update(stage_breaches)
    for row in rows:
        row["outcome"] = outcome_for(row)
        row["outcome_label"] = OUTCOMES[row["outcome"]]
    def totals(group):
        sold = len(group)
        result = {"sold": sold}
        result["sales_amount"] = None if any(r["sale_amount"] is None for r in group) else float(sum((Decimal(str(r["sale_amount"])) for r in group),Decimal("0")))
        for key in ("breached", "phase1_breached", "phase2_breached", "passed", "funded", "funded_breached", "collected_payout", "paid_then_breached_closed", "assigned", "still_phase1", "still_funded"):
            result[key] = sum(bool(r[key]) for r in group)
            result[key + "_rate"] = round(result[key] * 100 / sold, 1) if sold else 0
        result["paid_payout_count"] = sum(r["paid_payout_count"] for r in group)
        result["payout_amount"] = float(sum((Decimal(str(r["payout_amount"])) for r in group), Decimal("0")))
        result["awaiting_assignment"] = sold - result["assigned"]
        result["no_milestone"] = sum(not (r["breached"] or r["passed"] or r["funded"]) for r in group)
        result["outcomes"] = {key: sum(r["outcome"] == key for r in group) for key in OUTCOMES}
        result["not_funded_yet"] = sum(result["outcomes"][key] for key in ("awaiting_account", "no_recorded_result", "passed_not_funded"))
        result["failed_before_funded"] = result["outcomes"]["failed_before_funded"]
        result["needs_review"] = result["outcomes"]["needs_review"]
        result["reconciliation_total"] = sum(result["outcomes"].values())
        if result["reconciliation_total"] != sold:
            raise ValueError("Cohort outcomes do not reconcile")
        return result
    plans = defaultdict(list)
    for row in rows:
        plans[row["plan"]].append(row)
    def revenue_total(items):
        return dict(count=len(items), amount=None if any(r['amount'] is None for r in items) else
            float(sum((Decimal(str(r['amount'])) for r in items), Decimal('0'))), records=items)
    revenue = dict(new_purchases=revenue_total([r for r in revenue_rows if r['kind']=='new_purchase']),
        resets=revenue_total([r for r in revenue_rows if r['kind']=='reset']), total=revenue_total(revenue_rows))
    return {"success": True, "generated_at": generated.isoformat(), "cash_flow":cash_flow, "sales_revenue":revenue, "from": start, "to": end, "timezone": "Africa/Lagos", "summary": totals(rows), "outcome_labels": OUTCOMES, "plans": [{"plan": name, **totals(group)} for name, group in sorted(plans.items())], "rows": sorted(rows, key=lambda r: (r["sale_date"], r["purchase_id"]), reverse=True), "undated_sales_excluded": undated, "unlinked_paid_records": unlinked_paid, "definition": "Still in Phase 1 / Still Funded count purchases with a recorded open account in that stage now, including payout holds. Archived, closed, breached, passed evaluation and already-paid accounts are excluded; conflicting open stages require review. Approved original purchases by transaction date. Milestones cover their linked account history up to now; passed means at least one evaluation phase passed. Phase 1 and Phase 2 breach counts are distinct purchases with any recorded breach in the named evaluation stage; repeat accounts count once per stage, funded breaches are excluded, and stage totals may overlap. Counts overlap: a funded trader can receive payouts and later breach. Collected payouts are records marked paid, linked by exact account and owner; pending/approved requests are excluded. Amounts cover payments up to now for the selected sales cohort, not payments made only within the sale dates. Resets are excluded from original-purchase outcomes; sales_revenue includes approved original purchases and paid reset transactions separately and combined. cash_flow separately reports actual paid records by paid_at in Africa/Lagos, independent of the original purchase date; test/excluded records are omitted."}
