#!/usr/bin/env python3
"""
Brahmarsive weekly B2B pipeline & MQL-health report  —  process version Oct 2026.

Consumes a pre-assembled raw_input.json (built by build_raw_input.py from the
HubSpot MCP SQL pulls, because direct egress to api.hubapi.com is blocked here)
and writes, for run date D:

  snapshots/D.json              raw + every worklist id + per-contact state
  reports/D.md                  Headline + Sections 1-6
  reports/D_owner_<first>.md     one Section-5 block per owner (paste-ready)

Two bases, never mixed (spec, non-negotiable):
  * every CONTACT / SQL count comes from the contact object only;
  * every pipeline value comes from DEALS, rolled up via COMPANY.
Deal value is ALWAYS amount_in_home_currency (USD); raw amount + currency are
secondary reference only. A deal with empty/zero home value is flagged, never
back-filled from raw amount.

All lead-status rules use LABELS resolved from the live hs_lead_status
definition (raw_input['lead_status_map']); nothing is hard-coded to a guessed
internal value.

Run:  python3 pipeline.py --input raw_input.json
"""

import argparse
import datetime as dt
import html
import json
import os
import statistics
import sys

# =========================================================================
# EDITABLE CONSTANTS
# =========================================================================
PORTAL = "50467095"

DEALSTAGE_LABELS = {
    "1217017229": "Initial Engagement",
    "appointmentscheduled": "Qualified to Buy",
    "presentationscheduled": "Discovery & Trial",
    "1217017230": "Quote Sent",
    "contractsent": "Commitment to Buy",
    "decisionmakerboughtin": "Negotiation",
    "closedwon": "Closed Won",
    "closedlost": "Closed Lost",
}
STAGE_ORDER = [
    "Initial Engagement", "Qualified to Buy", "Discovery & Trial",
    "Quote Sent", "Commitment to Buy", "Negotiation",
]
CLOSED_STAGES = {"closedwon", "closedlost"}  # OPEN = everything else

SALES_OWNERS = ["Theo Zirogiannis", "Jack Makhlouf", "Anup Ghoshal", "Biju Rajesh"]
# Anyone else (incl. Nicola Cole, Ramjee, Unassigned) rolls into Nicola's block.

SALES_WORKING_STATUSES = ["Attempted to Contact", "Contacted"]   # labels

# VALID_STATUS_BY_LIFECYCLE — labels.
# NOTE (Oct 2026 reconciliation): the spec shorthand writes the NEW status as
# "New", but this portal's hs_lead_status definition labels value NEW as
# "New Lead". We use the portal's real label so the lead_status_map guard
# passes and matching is against the true label (never a guessed value).
NEW_LABEL = "New Lead"
VALID_STATUS_BY_LIFECYCLE = {
    "subscriber":            [NEW_LABEL, "Marketing Engaged"],
    "lead":                  [NEW_LABEL, "Marketing Engaged"],
    "marketingqualifiedlead": ["MQL", NEW_LABEL, "Unqualified"],
    "salesqualifiedlead":    ["Attempted to Contact", "Contacted"],
    "opportunity":           ["Qualified", "In Progress"],
    "customer":              ["Customer"],
}
# Opportunity rule: Qualified <=> num_associated_deals > 0 ; In Progress <=> 0 deals.

RECYCLE_DAYS = 90
RECYCLE_WARN_DAYS = 75
DEAL_IDLE_DAYS = 30
WINDOW_DAYS = 7
IDLE_BUCKETS = [30, 60]
QTB_STALE_DAYS = 14
OPEN_IDLE_DAYS = 14

CLAIM_WINDOW_RUN = "2026-10-12"
CLAIM_DEADLINE = "2026-10-16"

Q4_START = "2026-10-01"
Q4_END = "2026-12-31"
Q4_WEEKS = 13
Q4_TARGETS = {"new_deals": 20, "entered_trial": 7, "closed_won": 3}

MQL_FOLLOWUP_DAYS = 7

LIFECYCLE_LABELS = {
    "subscriber": "Email Contact", "lead": "Lead",
    "marketingqualifiedlead": "Marketing Qualified Lead",
    "salesqualifiedlead": "Sales Qualified Lead",
    "opportunity": "Opportunity", "customer": "Customer", "other": "Other",
}

SNAPSHOT_SCHEMA = "oct2026-v1"

# =========================================================================
# Helpers
# =========================================================================

def pdate(s):
    """Parse an ISO timestamp or YYYY-MM-DD to a date, else None."""
    if not s:
        return None
    try:
        return dt.date.fromisoformat(str(s)[:10])
    except ValueError:
        return None


def link(kind, rid):
    seg = {"contact": "0-1", "company": "0-2", "deal": "0-3"}[kind]
    return f"https://app.hubspot.com/contacts/{PORTAL}/record/{seg}/{rid}"


def _clean(s):
    return html.unescape(s) if s else s


def clink(c):
    return f"[{_clean(c['name']) or c['id']}]({link('contact', c['id'])})"


def dlink(d):
    return f"[{_clean(d['dealname']) or d['id']}]({link('deal', d['id'])})"


def colink(co):
    return f"[{_clean(co['name']) or '(blank)'}]({link('company', co['id'])})"


def money(x):
    return f"${x:,.0f}" if x is not None else "—"


def delta(cur, prev):
    if prev is None:
        return f"{cur}"
    d = cur - prev
    if d > 0:
        return f"{cur} (+{d})"
    if d < 0:
        return f"{cur} ({d})"
    return f"{cur} (=)"


# =========================================================================
# Core model
# =========================================================================

class Model:
    def __init__(self, raw, run_date):
        self.raw = raw
        self.run_date = run_date
        self.owners = raw["owners"]
        self.lead_status_map = raw["lead_status_map"]
        self.contacts = raw["contacts_b2b"]
        self.sql_all = raw["sql_all_types"]
        self.companies = raw["companies_b2b"]
        self.deals = raw["deals_b2b"]
        self.companies_by_id = {c["id"]: c for c in self.companies}
        self._guard()

    # --- guards -----------------------------------------------------------
    def _guard(self):
        if not self.companies or not self.contacts or not self.deals:
            sys.exit("GUARD: a core object pull is empty — refusing to run.")
        labels = set(self.lead_status_map.values())
        needed = set(SALES_WORKING_STATUSES)
        for lst in VALID_STATUS_BY_LIFECYCLE.values():
            needed.update(lst)
        missing = sorted(l for l in needed if l not in labels)
        if missing:
            sys.exit("GUARD: lead_status_map is missing label(s) used by the "
                     f"rules: {missing}. Fix the value->label reconciliation.")

    # --- generic -----------------------------------------------------------
    def owner_name(self, oid):
        if not oid:
            return "Unassigned"
        return self.owners.get(str(oid), f"Owner {oid}")

    def block_owner(self, name):
        return name if name in SALES_OWNERS else "Nicola Cole"

    def label(self, status_value):
        if status_value is None:
            return None
        return self.lead_status_map.get(status_value, status_value)

    def idle(self, date_str):
        d = pdate(date_str)
        return None if d is None else (self.run_date - d).days

    def in_window(self, date_str, days=WINDOW_DAYS):
        d = pdate(date_str)
        return d is not None and (self.run_date - d).days < days

    def is_new(self, date_str):
        return self.in_window(date_str, WINDOW_DAYS)

    # deals per company
    def company_deals(self, company_id):
        return [d for d in self.deals if d["company_id"] == company_id]


# =========================================================================
# Computations  (return plain dicts/lists so they serialise into the snapshot)
# =========================================================================

def open_deals(m):
    return [d for d in m.deals if d["dealstage"] not in CLOSED_STAGES]


def deal_idle(m, d):
    """Days since last activity; fall back to deal age if never touched."""
    base = d["notes_last_updated"] or d["createdate"]
    i = m.idle(base)
    return i if i is not None else None


def section1(m):
    opens = open_deals(m)
    # 1.1 by stage
    by_stage = {}
    for d in m.deals:
        lab = DEALSTAGE_LABELS.get(d["dealstage"], d["dealstage"])
        by_stage.setdefault(lab, []).append(d)
    s11 = []
    for lab in STAGE_ORDER:
        ds = [d for d in by_stage.get(lab, [])]
        idles = [deal_idle(m, d) for d in ds]
        idles = [x for x in idles if x is not None]
        usd = sum(d["amount_in_home_currency"] or 0 for d in ds)
        s11.append({
            "stage": lab, "qty": len(ds), "usd": usd,
            "median_idle": int(statistics.median(idles)) if idles else None,
            "idle_ge14": sum(1 for d in ds if (deal_idle(m, d) or 10**9) >= OPEN_IDLE_DAYS),
        })
    open_qty = sum(r["qty"] for r in s11)
    open_usd = sum(r["usd"] for r in s11)
    closed = {}
    for lab in ("Closed Won", "Closed Lost"):
        ds = by_stage.get(lab, [])
        closed[lab] = {"qty": len(ds), "usd": sum(d["amount_in_home_currency"] or 0 for d in ds)}

    # 1.2 by owner (open)
    own = {}
    for d in opens:
        o = m.owner_name(d["owner_id"])
        e = own.setdefault(o, {"qty": 0, "usd": 0.0})
        e["qty"] += 1
        e["usd"] += d["amount_in_home_currency"] or 0
    s12 = sorted(({"owner": o, **v} for o, v in own.items()), key=lambda x: -x["usd"])

    # concentration
    conc = None
    if open_usd > 0:
        top_owner = s12[0] if s12 else None
        biggest = max(opens, key=lambda d: d["amount_in_home_currency"] or 0, default=None)
        conc = {
            "top_owner": top_owner["owner"] if top_owner else None,
            "top_owner_share": round(100 * top_owner["usd"] / open_usd) if top_owner else 0,
            "top_deal": dlink(biggest) if biggest else None,
            "top_deal_usd": biggest["amount_in_home_currency"] if biggest else None,
            "top_deal_share": round(100 * (biggest["amount_in_home_currency"] or 0) / open_usd) if biggest else 0,
        }

    # 1.3 moved / updated this week
    moved, updated = [], []
    for d in opens:
        row = {"deal": dlink(d), "owner": m.owner_name(d["owner_id"]),
               "stage": DEALSTAGE_LABELS.get(d["dealstage"], d["dealstage"]),
               "usd": d["amount_in_home_currency"] or 0,
               "last": (d["notes_last_updated"] or "—")[:10]}
        if m.in_window(d["hs_v2_date_entered_current_stage"]):
            moved.append(row)
        elif m.in_window(d["hs_lastmodifieddate"]):
            updated.append(row)
    moved.sort(key=lambda r: -r["usd"])
    updated.sort(key=lambda r: -r["usd"])

    pct_idle14 = round(100 * sum(1 for d in opens if (deal_idle(m, d) or 10**9) >= OPEN_IDLE_DAYS) / len(opens)) if opens else 0
    return {"s11": s11, "open_qty": open_qty, "open_usd": open_usd, "closed": closed,
            "s12": s12, "concentration": conc, "moved": moved, "updated": updated,
            "open_count": len(opens), "pct_idle14": pct_idle14}


def section2(m):
    # 2.1 new companies by owner
    new_co = [co for co in m.companies if m.is_new(co["createdate"])]
    s21 = {}
    for co in new_co:
        s21.setdefault(m.owner_name(co["owner_id"]), []).append(co)
    new_co_no_owner = [co for co in new_co if not co["owner_id"]]

    # 2.2 new contacts on existing companies
    new_contacts = [c for c in m.contacts if m.is_new(c["createdate"])]
    on_existing = {}
    on_new_accounts = 0
    for c in new_contacts:
        cid = c["associatedcompanyid"]
        co = m.companies_by_id.get(cid) if cid else None
        if co is None:
            continue  # orphan handled in 3E
        if m.is_new(co["createdate"]):
            on_new_accounts += 1
        else:
            o = m.owner_name(c["owner_id"])
            lc = LIFECYCLE_LABELS.get(c["lifecyclestage"], c["lifecyclestage"])
            on_existing.setdefault(o, {}).setdefault(lc, []).append(c)

    # 2.3 SQLs by owner (contacts only)
    sqls = [c for c in m.contacts if c["lifecyclestage"] == "salesqualifiedlead"]
    s23 = {}
    for c in sqls:
        o = m.owner_name(c["owner_id"])
        e = s23.setdefault(o, {"qty": 0, "untouched30": 0, "untouched60": 0})
        e["qty"] += 1
        idle = m.idle(c["notes_last_updated"])
        if idle is None or idle >= 30:
            e["untouched30"] += 1
        if idle is None or idle >= 60:
            e["untouched60"] += 1
    s23_rows = sorted(({"owner": o, **v} for o, v in s23.items()), key=lambda x: -x["qty"])
    sql_total = len(sqls)
    sql_untouched30 = sum(r["untouched30"] for r in s23_rows)
    pct_sql_untouched30 = round(100 * sql_untouched30 / sql_total) if sql_total else 0
    return {"s21": s21, "new_co_no_owner": new_co_no_owner, "new_co_count": len(new_co),
            "on_existing": on_existing, "on_new_accounts": on_new_accounts,
            "new_contacts_count": len(new_contacts),
            "s23": s23_rows, "sql_total": sql_total,
            "sql_untouched30": sql_untouched30, "pct_sql_untouched30": pct_sql_untouched30}


def section3(m):
    opens = open_deals(m)
    # 3A companies missing owner/name
    s3a = [co for co in m.companies if (not co["owner_id"] or not co["name"])]
    s3a.sort(key=lambda co: pdate(co["createdate"]) or dt.date(1970, 1, 1), reverse=True)

    # 3B deal hygiene
    b_i = [d for d in opens if not d["amount_in_home_currency"]]
    b_ii = [d for d in opens if (deal_idle(m, d) or 10**9) >= DEAL_IDLE_DAYS]
    b_iii = [d for d in opens if (pdate(d["closedate"]) and pdate(d["closedate"]) < m.run_date)]
    b_iv = [d for d in opens if not d["owner_id"]]

    # 3C miscategorised
    s3c = []
    for c in m.contacts:
        lab = m.label(c["hs_lead_status"])
        if lab in SALES_WORKING_STATUSES and c["lifecyclestage"] in ("subscriber", "lead", "marketingqualifiedlead"):
            s3c.append(c)

    # 3D status mismatches
    s3d = []
    for c in m.contacts:
        lc = c["lifecyclestage"]
        lab = m.label(c["hs_lead_status"])
        valid = VALID_STATUS_BY_LIFECYCLE.get(lc)
        reason = None
        expected = None
        if valid is not None:
            if lc == "opportunity":
                deals = (c["num_associated_deals"] or 0) > 0
                if lab == "In Progress" and deals:
                    reason = "In Progress but has deal(s)"; expected = "Qualified"
                elif lab == "Qualified" and not deals:
                    reason = "Qualified but 0 deals"; expected = "In Progress"
                elif lab not in valid:
                    reason = "status invalid for Opportunity"; expected = "/".join(valid)
            else:
                if lab not in valid:
                    reason = "blank status" if lab is None else "status invalid for lifecycle"
                    expected = "/".join(valid)
        if reason:
            s3d.append({"c": c, "lifecycle": LIFECYCLE_LABELS.get(lc, lc),
                        "status": lab or "(blank)", "expected": expected, "reason": reason})

    # 3E orphans (new 7d, no company)
    s3e = [c for c in m.contacts if m.is_new(c["createdate"]) and not c["associatedcompanyid"]]

    # 3F lost-deal leftovers (Opportunity contacts whose company's deals are ALL closed lost)
    s3f = []
    for c in m.contacts:
        if c["lifecyclestage"] != "opportunity":
            continue
        cid = c["associatedcompanyid"]
        if not cid:
            continue
        cds = m.company_deals(cid)
        if cds and all(d["dealstage"] == "closedlost" for d in cds):
            s3f.append(c)

    # 3G MQL follow-up
    s3g = []
    for c in m.contacts:
        lab = m.label(c["hs_lead_status"])
        if lab != "MQL":
            continue
        no_owner = not c["owner_id"]
        entered = pdate(c["date_entered_mql"])
        stale = False
        if entered and (m.run_date - entered).days >= MQL_FOLLOWUP_DAYS:
            lu = pdate(c["notes_last_updated"])
            if lu is None or lu < entered:
                stale = True
        if stale or no_owner:
            s3g.append({"c": c, "stale": stale, "no_owner": no_owner})

    # 3H won-but-not-customer companies
    won_company_ids = {d["company_id"] for d in m.deals if d["dealstage"] == "closedwon" and d["company_id"]}
    s3h = [m.companies_by_id[cid] for cid in won_company_ids
           if cid in m.companies_by_id and m.companies_by_id[cid]["company_type"] == "PROSPECT"]

    return {"s3a": s3a, "b_i": b_i, "b_ii": b_ii, "b_iii": b_iii, "b_iv": b_iv,
            "s3c": s3c, "s3d": s3d, "s3e": s3e, "s3f": s3f, "s3g": s3g, "s3h": s3h}


def section4(m):
    def trigger(c, created, last):
        last_i = m.idle(last)
        if last_i is not None:
            return last_i > RECYCLE_DAYS
        cr = m.idle(created)
        return cr is not None and cr > RECYCLE_DAYS

    # 4A trigger match now (B2B SQL)
    s4a = []
    for c in m.contacts:
        if c["lifecyclestage"] != "salesqualifiedlead":
            continue
        if trigger(c, c["createdate"], c["notes_last_updated"]):
            s4a.append(c)
    # overdue = more than 1 day past threshold
    def overdue(c):
        last_i = m.idle(c["notes_last_updated"])
        if last_i is not None:
            return last_i > RECYCLE_DAYS + 1
        cr = m.idle(c["createdate"])
        return cr is not None and cr > RECYCLE_DAYS + 1
    s4a_overdue = [c for c in s4a if overdue(c)]

    # non-B2B SQL meeting trigger (B2B filter broken alarm)
    s4a_nonb2b = []
    for c in m.sql_all:
        if c["customer_type"] == "B2B":
            continue
        if trigger(c, c["createdate"], c["notes_last_updated"]):
            s4a_nonb2b.append(c)

    # 4C recycled this week
    s4c = [c for c in m.contacts if m.is_new(c["recycled_date"])]
    s4c_still_sql = [c for c in s4c if c["lifecyclestage"] == "salesqualifiedlead"]

    # 4D stuck recycles + re-promotions
    stuck, repromo = [], []
    for c in m.contacts:
        if not c["recycled_date"] or c["lifecyclestage"] != "salesqualifiedlead":
            continue
        rec = pdate(c["recycled_date"])
        sql = pdate(c["date_entered_sql"])
        if rec and sql:
            if sql < rec:
                stuck.append(c)
            elif sql > rec:
                repromo.append(c)
        elif rec and sql is None:
            stuck.append(c)
    return {"s4a": s4a, "s4a_overdue": s4a_overdue, "s4a_nonb2b": s4a_nonb2b,
            "s4c": s4c, "s4c_still_sql": s4c_still_sql, "stuck": stuck, "repromo": repromo}


def q4_scorecard(m):
    qs, qe = pdate(Q4_START), m.run_date
    def inq4(s):
        d = pdate(s)
        return d is not None and qs <= d <= min(pdate(Q4_END), qe)
    new_deals = [d for d in m.deals if inq4(d["createdate"])]
    entered_trial = [d for d in m.deals if inq4(d["date_entered_trial"])]
    closed_won = [d for d in m.deals if d["dealstage"] == "closedwon" and inq4(d["closedate"])]
    weeks_elapsed = (m.run_date - qs).days / 7.0
    frac = min(weeks_elapsed / Q4_WEEKS, 1.0)

    def contrib(ds):
        c = {}
        for d in ds:
            c[m.owner_name(d["owner_id"])] = c.get(m.owner_name(d["owner_id"]), 0) + 1
        return dict(sorted(c.items(), key=lambda x: -x[1]))

    rows = []
    for key, items, defn in (
        ("new_deals", new_deals, "deals created in Q4"),
        ("entered_trial", entered_trial, "deals that entered Discovery & Trial in Q4 (cumulative)"),
        ("closed_won", closed_won, "closedwon with close date in Q4"),
    ):
        tgt = Q4_TARGETS[key]
        exp = round(tgt * frac)
        rows.append({"key": key, "defn": defn, "actual": len(items), "target": tgt,
                     "expected": exp, "status": "✅" if len(items) >= exp else "⚠️",
                     "contrib": contrib(items)})
    return {"rows": rows, "weeks_elapsed": round(weeks_elapsed, 1),
            "new_deals_ids": [d["id"] for d in new_deals],
            "entered_trial_ids": [d["id"] for d in entered_trial],
            "closed_won_ids": [d["id"] for d in closed_won]}


def section6(m, s3, s4):
    opens = open_deals(m)
    # Sales Activity > Lead Status: 3C contacts created this week
    wf1 = [c for c in s3["s3c"] if m.is_new(c["createdate"])]
    # Meeting Booked > Contacted: "Contacted" at Email Contact/Lead/MQL
    wf2 = [c for c in m.contacts if m.label(c["hs_lead_status"]) == "Contacted"
           and c["lifecyclestage"] in ("subscriber", "lead", "marketingqualifiedlead")]
    # Stale SQL Recycler: overdue 4A + stuck 4D
    wf3 = s4["s4a_overdue"] + s4["stuck"]
    # Lifecycle > Lead Status Sync: 3D rows at Opportunity/Customer
    wf4 = [r for r in s3["s3d"] if r["c"]["lifecyclestage"] in ("opportunity", "customer")]
    # Deal Associated > Qualified: Opportunity + In Progress with deals>0
    wf5 = [c for c in m.contacts if c["lifecyclestage"] == "opportunity"
           and m.label(c["hs_lead_status"]) == "In Progress" and (c["num_associated_deals"] or 0) > 0]
    # Deal required fields: open deals created this week with empty/zero USD
    wf6 = [d for d in opens if m.is_new(d["createdate"]) and not d["amount_in_home_currency"]]
    return [
        {"name": "Sales Activity > Lead Status", "healthy": "3C contacts created this week = 0", "offenders": wf1, "kind": "contact"},
        {"name": "Meeting Booked > Contacted", "healthy": "no \"Contacted\" at Email Contact / Lead / MQL", "offenders": wf2, "kind": "contact"},
        {"name": "Stale SQL Recycler", "healthy": "4A overdue = 0 and 4D stuck = 0", "offenders": wf3, "kind": "contact"},
        {"name": "Lifecycle > Lead Status Sync", "healthy": "3D rows at Opportunity/Customer = 0", "offenders": [r["c"] for r in wf4], "kind": "contact"},
        {"name": "Deal Associated > Qualified", "healthy": "Opportunity + In Progress with deals > 0 = 0", "offenders": wf5, "kind": "contact"},
        {"name": "Deal required fields", "healthy": "open deals created this week with empty/zero USD = 0", "offenders": wf6, "kind": "deal"},
    ]


# =========================================================================
# Snapshot / week-on-week
# =========================================================================

def load_prev(snap_dir, run_date):
    if not os.path.isdir(snap_dir):
        return None
    cands = []
    for n in os.listdir(snap_dir):
        if not n.endswith(".json"):
            continue
        try:
            d = dt.date.fromisoformat(n[:-5])
        except ValueError:
            continue
        if d < run_date:
            cands.append((d, n))
    if not cands:
        return None
    cands.sort()
    prev = json.load(open(os.path.join(snap_dir, cands[-1][1])))
    if prev.get("schema") != SNAPSHOT_SCHEMA:
        return None  # not comparable (old format) — comparison restarts
    return prev


# =========================================================================
# Rendering
# =========================================================================

def render(m, s1, s2, s3, s4, q4, wf, prev):
    A = []
    P = A.append
    date = m.run_date.isoformat()
    pm = prev.get("headline") if prev else None

    def hd(cur, key):
        return delta(cur, pm.get(key) if pm else None)

    P(f"# Brahmarsive Weekly Pipeline & MQL Health — {date}")
    P("")
    P(f"*Scope: B2B only. Contacts `customer_type = B2B`; companies "
      f"`customer_type__cloned_ = B2B`; deals scoped via their B2B company. "
      f"Contact counts come from the contact object; pipeline value from deals "
      f"(`amount_in_home_currency`, USD). Generated {m.raw.get('generated_at','')} ."
      f" Process version Oct 2026.*")
    P("")
    if not prev:
        P("> **Week-on-week:** no comparable prior snapshot in this format — "
          "deltas begin next run.")
        P("")
    else:
        P(f"> **Week-on-week:** deltas vs `{prev['run_date']}`.")
        P("")

    # ---- Q4 SCORECARD ----------------------------------------------------
    P("## Q4 Scorecard")
    P("")
    P(f"*Q4 {Q4_START} → {Q4_END}. Week {q4['weeks_elapsed']} of {Q4_WEEKS}. "
      f"Expected-by-now = target × (weeks elapsed ÷ {Q4_WEEKS}).*")
    P("")
    P("| Metric | Definition | Actual | Target | Expected by now | Status |")
    P("|---|---|---|---|---|---|")
    pq = prev.get("q4") if prev else None
    for r in q4["rows"]:
        pv = pq.get(r["key"]) if pq else None
        P(f"| {r['key'].replace('_',' ').title()} | {r['defn']} | "
          f"{delta(r['actual'], pv)} | {r['target']} | {r['expected']} | {r['status']} |")
    P("")
    for r in q4["rows"]:
        if r["contrib"]:
            contrib = ", ".join(f"{k} {v}" for k, v in r["contrib"].items())
            P(f"- **{r['key'].replace('_',' ').title()}** by owner: {contrib}")
    P("")

    # ---- HEADLINE FLAGS --------------------------------------------------
    wf_warn = sum(1 for w in wf if w["offenders"])
    P("## Headline Flags")
    P("")
    P(f"- **Workflow checks:** {'✅ all 6 healthy' if wf_warn == 0 else f'⚠️ {wf_warn} of 6 firing wrong'} "
      f"(see Section 6)")
    P(f"- **Deals that changed stage this week:** {hd(len(s1['moved']),'deals_moved')}")
    P(f"- **Open deals idle {OPEN_IDLE_DAYS}+ days:** {s1['pct_idle14']}% "
      f"({sum(1 for d in open_deals(m) if (deal_idle(m,d) or 10**9)>=OPEN_IDLE_DAYS)} of {s1['open_count']})")
    P(f"- **B2B SQLs untouched 30+ days:** {s2['pct_sql_untouched30']}% "
      f"({s2['sql_untouched30']} of {s2['sql_total']})")
    P(f"- **Miscategorised leads (3C):** {hd(len(s3['s3c']),'misc')}")
    P(f"- **Status mismatches (3D):** {hd(len(s3['s3d']),'mismatch')}")
    P(f"- **Stuck recycles (4D):** {hd(len(s4['stuck']),'stuck')}")
    P(f"- **Open deals past close date (3B iii):** {hd(len(s3['b_iii']),'past_close')}")
    P(f"- **Open deals missing/zero USD (3B i):** {hd(len(s3['b_i']),'zero_usd')}")
    P(f"- **New accounts (7d) with no owner:** {hd(len(s2['new_co_no_owner']),'new_no_owner')}")
    P(f"- **Recycled this week (4C):** {hd(len(s4['s4c']),'recycled')}")
    if s4["s4a_nonb2b"]:
        P(f"- **⚠️ ALERT:** {len(s4['s4a_nonb2b'])} NON-B2B SQL(s) meet the recycler "
          f"trigger — the B2B filter on the recycler may be broken (see 4A).")
    P("")

    # ---- SECTION 1 -------------------------------------------------------
    P("## Section 1 — Current Pipeline Status")
    P("")
    P("### 1.1 Open pipeline by stage")
    P("")
    P("| Stage | Deals | Total USD | Median days idle | Idle ≥14d |")
    P("|---|---|---|---|---|")
    for r in s1["s11"]:
        mi = r["median_idle"] if r["median_idle"] is not None else "—"
        P(f"| {r['stage']} | {r['qty']} | {money(r['usd'])} | {mi} | {r['idle_ge14']} |")
    P(f"| **Open subtotal** | **{s1['open_qty']}** | **{money(s1['open_usd'])}** | | |")
    P("")
    P(f"*Reference (not in open subtotal):* Closed Won "
      f"{s1['closed'].get('Closed Won',{}).get('qty',0)} / {money(s1['closed'].get('Closed Won',{}).get('usd',0))} · "
      f"Closed Lost {s1['closed'].get('Closed Lost',{}).get('qty',0)} / {money(s1['closed'].get('Closed Lost',{}).get('usd',0))}")
    P("")
    P("### 1.2 Open pipeline by sales owner")
    P("")
    P("| Owner | Open deals | Open USD |")
    P("|---|---|---|")
    for r in s1["s12"]:
        P(f"| {r['owner']} | {r['qty']} | {money(r['usd'])} |")
    P("")
    if s1["concentration"]:
        c = s1["concentration"]
        P(f"*Concentration: {c['top_owner']} holds {c['top_owner_share']}% of open value; "
          f"largest single deal {c['top_deal']} = {money(c['top_deal_usd'])} "
          f"({c['top_deal_share']}% of open pipeline).*")
        P("")
    P("### 1.3 Updated / moved in the last 7 days")
    P("")
    if s1["moved"]:
        P("**Stage moved** (entered current stage this week):")
        P("")
        P("| Deal | Owner | Current stage | USD | Last activity |")
        P("|---|---|---|---|---|")
        for r in s1["moved"]:
            P(f"| {r['deal']} | {r['owner']} | {r['stage']} | {money(r['usd'])} | {r['last']} |")
        P("")
    else:
        P("- No deals changed stage this week.")
        P("")
    if s1["updated"]:
        P("**Updated** (field change this week, no stage move):")
        P("")
        P("| Deal | Owner | Stage | USD | Last activity |")
        P("|---|---|---|---|---|")
        for r in s1["updated"]:
            P(f"| {r['deal']} | {r['owner']} | {r['stage']} | {money(r['usd'])} | {r['last']} |")
        P("")

    # ---- SECTION 2 -------------------------------------------------------
    P("## Section 2 — New Pipeline Status")
    P("")
    P(f"### 2.1 New companies created in last 7 days ({s2['new_co_count']})")
    P("")
    if s2["s21"]:
        for o in sorted(s2["s21"]):
            cos = s2["s21"][o]
            flag = " ⚠️ no owner" if o == "Unassigned" else ""
            P(f"- **{o}**{flag} ({len(cos)}): " + ", ".join(colink(co) for co in cos))
        P("")
    else:
        P("- None this week.")
        P("")
    P(f"### 2.2 New contacts on existing companies in last 7 days")
    P("")
    P(f"*Also {s2['on_new_accounts']} new contact(s) landed on brand-new accounts "
      f"(company created this week); those are counted with 2.1, not here.*")
    P("")
    if s2["on_existing"]:
        for o in sorted(s2["on_existing"]):
            P(f"- **{o}**")
            for lc in sorted(s2["on_existing"][o]):
                cs = s2["on_existing"][o][lc]
                P(f"  - {lc} ({len(cs)}): " + ", ".join(clink(c) for c in cs))
        P("")
    else:
        P("- None this week.")
        P("")
    P(f"### 2.3 SQLs by sales owner (contacts only — true SQL total)")
    P("")
    P("| Owner | SQLs | Untouched 30+d | Untouched 60+d |")
    P("|---|---|---|---|")
    for r in s2["s23"]:
        P(f"| {r['owner']} | {r['qty']} | {r['untouched30']} | {r['untouched60']} |")
    P(f"| **Total** | **{s2['sql_total']}** | "
      f"**{sum(r['untouched30'] for r in s2['s23'])}** | "
      f"**{sum(r['untouched60'] for r in s2['s23'])}** |")
    P("")

    # ---- SECTION 3 -------------------------------------------------------
    P("## Section 3 — Admin / Data-Hygiene Worklist")
    P("")
    P(f"### 3A Companies to complete — missing owner and/or name ({len(s3['s3a'])}) · owner: Nicola")
    P("")
    if s3["s3a"]:
        P("| Company | Created | Owner | Name | Original source | Created by |")
        P("|---|---|---|---|---|---|")
        for co in s3["s3a"][:80]:
            P(f"| {colink(co)} | {(co['createdate'] or '—')[:10]} | "
              f"{m.owner_name(co['owner_id']) if co['owner_id'] else 'none'} | "
              f"{_clean(co['name']) or 'blank'} | {co['original_source'] or '—'} | "
              f"{m.owner_name(co['created_by']) if co['created_by'] else '—'} |")
        if len(s3["s3a"]) > 80:
            P(f"| … | +{len(s3['s3a'])-80} more | | | | |")
        P("")
    else:
        P("- None.")
        P("")
    # 3B
    P("### 3B Deal hygiene (open B2B deals)")
    P("")
    for key, title in (("b_i", "amount_in_home_currency empty or 0"),
                       ("b_ii", f"idle {DEAL_IDLE_DAYS}+ days"),
                       ("b_iii", "close date in the past"),
                       ("b_iv", "no deal owner")):
        ds = s3[key]
        P(f"**({'i ii iii iv'.split()[['b_i','b_ii','b_iii','b_iv'].index(key)]}) {title} — {len(ds)}**")
        P("")
        if ds:
            P("| Deal | Stage | Owner | USD | Last activity | Close date |")
            P("|---|---|---|---|---|---|")
            for d in sorted(ds, key=lambda x: -(x['amount_in_home_currency'] or 0)):
                P(f"| {dlink(d)} | {DEALSTAGE_LABELS.get(d['dealstage'], d['dealstage'])} | "
                  f"{m.owner_name(d['owner_id'])} | {money(d['amount_in_home_currency'])} | "
                  f"{(d['notes_last_updated'] or '—')[:10]} | {(d['closedate'] or '—')[:10]} |")
            P("")
        else:
            P("- None.")
            P("")
    # 3C
    P(f"### 3C Miscategorised leads ({len(s3['s3c'])})")
    P("")
    P("*Sales is working these (lead status Attempted to Contact / Contacted) but "
      "lifecycle is still Email Contact / Lead / MQL — should be SQL or beyond.*")
    P("")
    _by_owner_contacts(P, m, s3["s3c"], extra=lambda c: f"{LIFECYCLE_LABELS.get(c['lifecyclestage'],c['lifecyclestage'])} · {m.label(c['hs_lead_status'])}")
    # 3D
    P(f"### 3D Status mismatches ({len(s3['s3d'])})")
    P("")
    if s3["s3d"]:
        groups = {}
        for r in s3["s3d"]:
            groups.setdefault(m.owner_name(r["c"]["owner_id"]), []).append(r)
        for o in sorted(groups):
            P(f"- **{o}** ({len(groups[o])})")
            for r in groups[o][:60]:
                P(f"  - {clink(r['c'])} — {r['lifecycle']} · now *{r['status']}* → expected *{r['expected']}* ({r['reason']})")
        P("")
    else:
        P("- None.")
        P("")
    # 3E
    P(f"### 3E Orphan contacts — new (7d), not linked to a company ({len(s3['s3e'])})")
    P("")
    _by_owner_contacts(P, m, s3["s3e"])
    # 3F
    P(f"### 3F Lost-deal leftovers — Opportunity contacts whose company's deals are all Closed Lost ({len(s3['s3f'])})")
    P("")
    P("*Company-level proxy (contact→company→deals): these sit at Opportunity/Qualified "
      "with no open or won deal. Rule TBC — likely recycle to MQL + Unqualified \"Lost deal\".*")
    P("")
    _by_owner_contacts(P, m, s3["s3f"])
    # 3G
    P(f"### 3G MQL follow-up ({len(s3['s3g'])})")
    P("")
    if s3["s3g"]:
        groups = {}
        for r in s3["s3g"]:
            groups.setdefault(m.owner_name(r["c"]["owner_id"]), []).append(r)
        for o in sorted(groups):
            P(f"- **{o}** ({len(groups[o])})")
            for r in groups[o]:
                tags = []
                if r["stale"]:
                    tags.append(f"no activity {MQL_FOLLOWUP_DAYS}+d since MQL")
                if r["no_owner"]:
                    tags.append("no owner")
                P(f"  - {clink(r['c'])} — {', '.join(tags)}")
        P("")
    else:
        P("- None.")
        P("")
    # 3H
    P(f"### 3H Won but not Customer — companies with a Closed Won deal still typed Prospect ({len(s3['s3h'])}) · owner: Nicola")
    P("")
    if s3["s3h"]:
        for co in s3["s3h"]:
            P(f"- {colink(co)}")
        P("")
    else:
        P("- None.")
        P("")

    # ---- SECTION 4 -------------------------------------------------------
    P("## Section 4 — Recycler Health Check")
    P("")
    P(f"*Live recycler: B2B SQL AND (last activity > {RECYCLE_DAYS}d ago OR "
      f"(no activity ever AND created > {RECYCLE_DAYS}d ago)) → MQL + Unqualified "
      f"\"Stalled – no activity 90d\" + recycled_date + nurture enrol. Diagnosis only; "
      f"no records are changed here.*")
    P("")
    P(f"### 4A Trigger match now ({len(s4['s4a'])})")
    P("")
    claim_closed = m.run_date > pdate(CLAIM_DEADLINE)
    if claim_closed:
        if s4["s4a_overdue"]:
            P(f"⚠️ **ALERT: {len(s4['s4a_overdue'])} B2B SQL(s) are >1 day past threshold "
              f"and still not recycled — the recycler is not firing.**")
        else:
            P("- ✅ No B2B SQL is overdue past the recycler threshold.")
        P("")
    if s4["s4a"]:
        _by_owner_contacts(P, m, s4["s4a"], extra=lambda c: f"idle {m.idle(c['notes_last_updated']) if c['notes_last_updated'] else 'never (age '+str(m.idle(c['createdate']))+'d)'}")
    else:
        P("- No B2B SQL currently meets the trigger.")
        P("")
    if s4["s4a_nonb2b"]:
        P(f"⚠️ **ALERT: {len(s4['s4a_nonb2b'])} NON-B2B SQL(s) also meet the trigger "
          f"(should be impossible — B2B filter on the recycler may be broken):**")
        for c in s4["s4a_nonb2b"][:30]:
            P(f"  - {clink(c)} — {c['customer_type']}")
        P("")
    P(f"### 4C Recycled this week ({len(s4['s4c'])})")
    P("")
    if s4["s4c"]:
        groups = {}
        for c in s4["s4c"]:
            groups.setdefault(m.owner_name(c["owner_id"]), []).append(c)
        for o in sorted(groups):
            P(f"- **{o}** ({len(groups[o])}): " + ", ".join(clink(c) for c in groups[o]))
        if s4["s4c_still_sql"]:
            P(f"- ⚠️ {len(s4['s4c_still_sql'])} still at SQL after recycle → see 4D.")
        else:
            P("- ✅ All recycled-this-week contacts are now at MQL.")
        P("")
    else:
        P("- None recycled this week.")
        P("")
    P(f"### 4D Stuck recycles ({len(s4['stuck'])}) · Re-promotions ({len(s4['repromo'])})")
    P("")
    if s4["stuck"]:
        P(f"⚠️ **ALERT: recycled_date set but still at SQL with SQL-entry before recycle "
          f"(lifecycle not cleared):**")
        _by_owner_contacts(P, m, s4["stuck"])
    else:
        P("- ✅ No stuck recycles.")
        P("")
    if s4["repromo"]:
        P("*Re-promotions (recycled then legitimately re-engaged — info only):*")
        for c in s4["repromo"][:40]:
            P(f"- {clink(c)}")
        P("")

    # ---- SECTION 5 -------------------------------------------------------
    P("## Section 5 — Owner Action Lists")
    P("")
    blocks = build_owner_blocks(m, s1, s2, s3, s4, prev)
    order = SALES_OWNERS + ["Nicola Cole"]
    for owner in order:
        body = blocks.get(owner, [])
        P(f"### {owner}")
        P("")
        if not body:
            P("- Nothing outstanding this week.")
            P("")
        else:
            A.extend(body)
            P("")

    # ---- SECTION 6 -------------------------------------------------------
    P("## Section 6 — Workflow Firing Checks (built ≠ working)")
    P("")
    P("| Workflow | Healthy if | Status |")
    P("|---|---|---|")
    pcnt = prev.get("wf") if prev else None
    for w in wf:
        st = "✅" if not w["offenders"] else f"⚠️ {len(w['offenders'])}"
        P(f"| {w['name']} | {w['healthy']} | {st} |")
    P("")
    for w in wf:
        if w["offenders"]:
            P(f"**⚠️ {w['name']} — offending records ({len(w['offenders'])}):**")
            items = w["offenders"]
            rendered = [dlink(x) if w["kind"] == "deal" else clink(x) for x in items[:40]]
            P("  " + ", ".join(rendered) + (f" … +{len(items)-40} more" if len(items) > 40 else ""))
            P("")

    P("---")
    P(f"*Snapshot `snapshots/{date}.json` · report `reports/{date}.md` · "
      f"per-owner files `reports/{date}_owner_*.md`.*")
    P("")
    return "\n".join(A)


def _by_owner_contacts(P, m, contacts, extra=None):
    if not contacts:
        P("- None.")
        P("")
        return
    groups = {}
    for c in contacts:
        groups.setdefault(m.owner_name(c["owner_id"]), []).append(c)
    for o in sorted(groups):
        P(f"- **{o}** ({len(groups[o])})")
        for c in groups[o][:60]:
            suffix = f" — {extra(c)}" if extra else ""
            P(f"  - {clink(c)}{suffix}")
        if len(groups[o]) > 60:
            P(f"  - … +{len(groups[o])-60} more")
    P("")


# =========================================================================
# Section 5 — owner blocks
# =========================================================================

def build_owner_blocks(m, s1, s2, s3, s4, prev):
    blocks = {o: [] for o in SALES_OWNERS + ["Nicola Cole"]}

    def owner_of_contact(c):
        return m.block_owner(m.owner_name(c["owner_id"]))

    def owner_of_deal(d):
        return m.block_owner(m.owner_name(d["owner_id"]))

    # 5a changed this week (needs comparable prev per-contact state)
    prev_state = prev.get("contact_state") if prev else None
    changed = {}
    if prev_state:
        for c in m.contacts:
            old = prev_state.get(c["id"])
            if not old:
                continue
            old_lc, old_ls = old
            if old_lc != c["lifecyclestage"] or old_ls != c["hs_lead_status"]:
                changed.setdefault(owner_of_contact(c), []).append((c, old_lc, old_ls))

    # 5b recycling in next 15 days (their SQLs with last activity 75-89d, or no activity created 75-89d)
    warn = {}
    for c in m.contacts:
        if c["lifecyclestage"] != "salesqualifiedlead":
            continue
        li = m.idle(c["notes_last_updated"])
        age = m.idle(c["createdate"])
        hit = (li is not None and RECYCLE_WARN_DAYS <= li < RECYCLE_DAYS) or \
              (li is None and age is not None and RECYCLE_WARN_DAYS <= age < RECYCLE_DAYS)
        if hit:
            warn.setdefault(owner_of_contact(c), []).append(c)

    # 5d recycled this week (from 4C)
    recyc = {}
    for c in s4["s4c"]:
        recyc.setdefault(owner_of_contact(c), []).append(c)

    # 5e deals needing attention (3B i/ii/iii)
    deal_attn = {}
    for key in ("b_i", "b_ii", "b_iii"):
        for d in s3[key]:
            deal_attn.setdefault(owner_of_deal(d), {}).setdefault(d["id"], (d, []))[1].append(key)
    # 5f data fixes (3C,3D,3E,4D)
    fixes = {}
    for c in s3["s3c"]:
        fixes.setdefault(owner_of_contact(c), []).append((c, "miscategorised (3C)"))
    for r in s3["s3d"]:
        fixes.setdefault(owner_of_contact(r["c"]), []).append((r["c"], f"status mismatch (3D): {r['status']}→{r['expected']}"))
    for c in s3["s3e"]:
        fixes.setdefault(owner_of_contact(c), []).append((c, "orphan — no company (3E)"))
    for c in s4["stuck"]:
        fixes.setdefault(owner_of_contact(c), []).append((c, "stuck recycle (4D)"))

    claim_closed = m.run_date > pdate(CLAIM_DEADLINE)

    for owner in blocks:
        body = []
        # a
        if prev_state and changed.get(owner):
            body.append(f"**a. Your records changed this week** ({len(changed[owner])}) — review; flag anything wrong:")
            body.append("")
            for c, olc, ols in changed[owner][:60]:
                body.append(f"- {clink(c)}: {olc}/{m.label(ols) or '—'} → {c['lifecyclestage']}/{m.label(c['hs_lead_status']) or '—'}")
            body.append("")
        # b
        if warn.get(owner):
            body.append(f"**b. Recycling in the next 15 days** ({len(warn[owner])}) — log activity now or they return to marketing:")
            body.append("")
            for c in warn[owner][:60]:
                li = m.idle(c["notes_last_updated"])
                body.append(f"- {clink(c)} — last activity {li if li is not None else 'never, age '+str(m.idle(c['createdate']))} days ago")
            body.append("")
        # d
        if recyc.get(owner):
            body.append(f"**d. Recycled this week** ({len(recyc[owner])}):")
            body.append("")
            for c in recyc[owner]:
                body.append(f"- {clink(c)}")
            body.append("")
        # e
        if deal_attn.get(owner):
            rows = deal_attn[owner]
            body.append(f"**e. Deals needing attention** ({len(rows)}):")
            body.append("")
            label = {"b_i": "zero/empty USD", "b_ii": f"idle {DEAL_IDLE_DAYS}+d", "b_iii": "past close date"}
            for did, (d, keys) in sorted(rows.items(), key=lambda kv: -(kv[1][0]['amount_in_home_currency'] or 0)):
                body.append(f"- {dlink(d)} ({money(d['amount_in_home_currency'])}) — " + ", ".join(label[k] for k in keys))
            body.append("")
        # f
        if fixes.get(owner):
            body.append(f"**f. Data fixes** ({len(fixes[owner])}):")
            body.append("")
            for c, why in fixes[owner][:80]:
                body.append(f"- {clink(c)} — {why}")
            body.append("")
        blocks[owner] = body

    # Nicola extras: 3A, 3H, one-off reminder
    nb = blocks["Nicola Cole"]
    extra = []
    if s3["s3a"]:
        extra.append(f"**3A. Companies to complete** ({len(s3['s3a'])}) — missing owner/name; see Section 3A table.")
        extra.append("")
    if s3["s3h"]:
        extra.append(f"**3H. Won but not Customer** ({len(s3['s3h'])}):")
        extra.append("")
        for co in s3["s3h"]:
            extra.append(f"- {colink(co)}")
        extra.append("")
    if claim_closed and s4["s4a"]:
        extra.append(f"**⚠️ Claim window closed** — open the Stale SQL Recycler workflow and "
                     f"manually enrol the remaining {len(s4['s4a'])} contact(s) still matching the trigger (Section 4A).")
        extra.append("")
    blocks["Nicola Cole"] = extra + nb
    return blocks


# =========================================================================
# Snapshot assembly
# =========================================================================

def build_snapshot(m, s1, s2, s3, s4, q4, wf):
    headline = {
        "deals_moved": len(s1["moved"]),
        "pct_open_idle14": s1["pct_idle14"],
        "pct_sql_untouched30": s2["pct_sql_untouched30"],
        "misc": len(s3["s3c"]),
        "mismatch": len(s3["s3d"]),
        "stuck": len(s4["stuck"]),
        "past_close": len(s3["b_iii"]),
        "zero_usd": len(s3["b_i"]),
        "new_no_owner": len(s2["new_co_no_owner"]),
        "recycled": len(s4["s4c"]),
        "orphans": len(s3["s3e"]),
    }
    wfc = {w["name"]: len(w["offenders"]) for w in wf}
    return {
        "schema": SNAPSHOT_SCHEMA,
        "run_date": m.run_date.isoformat(),
        "generated_at": m.raw.get("generated_at"),
        "headline": headline,
        "q4": {r["key"]: r["actual"] for r in q4["rows"]},
        "wf": wfc,
        "counts": {
            "contacts_b2b": len(m.contacts), "companies_b2b": len(m.companies),
            "deals_b2b": len(m.deals), "sql_total": s2["sql_total"],
            "open_deals": s1["open_count"], "open_usd": round(s1["open_usd"]),
            "s3c": len(s3["s3c"]), "s3d": len(s3["s3d"]), "s3e": len(s3["s3e"]),
            "s3f": len(s3["s3f"]), "s3g": len(s3["s3g"]), "s3h": len(s3["s3h"]),
            "s4a": len(s4["s4a"]), "s4c": len(s4["s4c"]), "stuck": len(s4["stuck"]),
        },
        "worklist_ids": {
            "s3a": [c["id"] for c in s3["s3a"]],
            "b_i": [d["id"] for d in s3["b_i"]], "b_ii": [d["id"] for d in s3["b_ii"]],
            "b_iii": [d["id"] for d in s3["b_iii"]],
            "s3c": [c["id"] for c in s3["s3c"]],
            "s3d": [r["c"]["id"] for r in s3["s3d"]],
            "s3e": [c["id"] for c in s3["s3e"]],
            "s3f": [c["id"] for c in s3["s3f"]],
            "s3h": [co["id"] for co in s3["s3h"]],
            "s4a": [c["id"] for c in s4["s4a"]],
            "s4c": [c["id"] for c in s4["s4c"]],
            "stuck": [c["id"] for c in s4["stuck"]],
            "q4_new_deals": q4["new_deals_ids"],
            "q4_entered_trial": q4["entered_trial_ids"],
            "q4_closed_won": q4["closed_won_ids"],
        },
        "contact_state": {c["id"]: [c["lifecyclestage"], c["hs_lead_status"]] for c in m.contacts},
    }


# =========================================================================
# Main
# =========================================================================

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True, help="Pre-assembled raw_input.json")
    ap.add_argument("--date", help="Run date YYYY-MM-DD (default today UTC)")
    ap.add_argument("--outdir", default=".")
    args = ap.parse_args()

    raw = json.load(open(args.input))
    run_date = dt.date.fromisoformat(args.date) if args.date else dt.datetime.now(dt.timezone.utc).date()

    m = Model(raw, run_date)
    s1 = section1(m)
    s2 = section2(m)
    s3 = section3(m)
    s4 = section4(m)
    q4 = q4_scorecard(m)
    wf = section6(m, s3, s4)

    snap_dir = os.path.join(args.outdir, "snapshots")
    rep_dir = os.path.join(args.outdir, "reports")
    os.makedirs(snap_dir, exist_ok=True)
    os.makedirs(rep_dir, exist_ok=True)

    prev = load_prev(snap_dir, run_date)
    report = render(m, s1, s2, s3, s4, q4, wf, prev)
    snapshot = build_snapshot(m, s1, s2, s3, s4, q4, wf)

    date = run_date.isoformat()
    with open(os.path.join(snap_dir, f"{date}.json"), "w") as f:
        json.dump(snapshot, f, indent=1)
    with open(os.path.join(rep_dir, f"{date}.md"), "w") as f:
        f.write(report)

    # per-owner Section-5 files
    blocks = build_owner_blocks(m, s1, s2, s3, s4, prev)
    for owner in SALES_OWNERS + ["Nicola Cole"]:
        first = owner.split()[0].lower()
        body = blocks.get(owner, [])
        lines = [f"# {owner} — pipeline actions, week of {date}", ""]
        lines += body if body else ["- Nothing outstanding this week.", ""]
        with open(os.path.join(rep_dir, f"{date}_owner_{first}.md"), "w") as f:
            f.write("\n".join(lines))

    print(f"Wrote reports/{date}.md and snapshots/{date}.json")
    print(f"prev comparable snapshot: {prev['run_date'] if prev else 'none (deltas start next run)'}")


if __name__ == "__main__":
    main()
