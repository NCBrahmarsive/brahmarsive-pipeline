#!/usr/bin/env python3
"""
Brahmarsive weekly B2B pipeline & MQL-health routine  (process version: Oct 2026).

This script NEVER fetches live. It consumes a pre-pulled `raw_input.json`
(built from the HubSpot MCP tools per the routine spec) and produces:

  snapshots/YYYY-MM-DD.json              -- raw + every worklist id (machine / diff)
  reports/YYYY-MM-DD.md                  -- Headline + Sections 1-6
  reports/YYYY-MM-DD_owner_<first>.md    -- one file per sales owner (+ Nicola)

Run:
  python3 pipeline.py --input raw_input.json [--date YYYY-MM-DD] [--outdir .]

Scope / join rules (non-negotiable, enforced here):
  * B2B only everywhere.
  * Two bases, never mixed: contact counts come from the CONTACT object;
    pipeline value comes from DEALS (rolled up at company level).
  * Deal USD value = amount_in_home_currency. If empty/0 -> FLAG (never fall
    back to raw amount). Raw amount + currency shown only as secondary ref.
  * All contact<->company joins are done here, from the pulled scalar ids.
  * Lead status uses LABELS resolved from the pulled lead_status_map.
"""

import argparse
import datetime as dt
import json
import os
import sys

# =========================================================================
# EDITABLE CONSTANTS
# =========================================================================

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
CLOSED_WON_LABEL = "Closed Won"
CLOSED_LOST_LABEL = "Closed Lost"
# The internal dealstage value for the "Discovery & Trial" stage, used for the
# Q4 "entered trial" metric's date-entered property.
TRIAL_STAGE_VALUE = "presentationscheduled"

SALES_OWNERS = ["Theo Zirogiannis", "Jack Makhlouf", "Anup Ghoshal", "Biju Rajesh"]
# Anyone else (incl. Nicola Cole, Ramjee, Unassigned) rolls into Nicola's block.
NICOLA_NAME = "Nicola Cole"

SALES_WORKING_STATUSES = ["Attempted to Contact", "Contacted"]   # labels

VALID_STATUS_BY_LIFECYCLE = {
    "subscriber":             ["New", "Marketing Engaged"],
    "lead":                   ["New", "Marketing Engaged"],
    "marketingqualifiedlead": ["MQL", "New", "Unqualified"],
    "salesqualifiedlead":     ["Attempted to Contact", "Contacted"],
    "opportunity":            ["Qualified", "In Progress"],
    "customer":               ["Customer"],
}

RECYCLE_DAYS = 90
RECYCLE_WARN_DAYS = 75
DEAL_IDLE_DAYS = 30
WINDOW_DAYS = 7
IDLE_BUCKETS = [30, 60]
QTB_STALE_DAYS = 14
CLAIM_WINDOW_RUN = "2026-10-12"
CLAIM_DEADLINE = "2026-10-16"
Q4_START = "2026-10-01"
Q4_END = "2026-12-31"
Q4_WEEKS = 13
Q4_TARGETS = {"new_deals": 20, "entered_trial": 7, "closed_won": 3}
MQL_FOLLOWUP_DAYS = 7

PORTAL = "50467095"
LINK_CONTACT = f"https://app.hubspot.com/contacts/{PORTAL}/record/0-1/{{id}}"
LINK_COMPANY = f"https://app.hubspot.com/contacts/{PORTAL}/record/0-2/{{id}}"
LINK_DEAL = f"https://app.hubspot.com/contacts/{PORTAL}/record/0-3/{{id}}"

LIFECYCLE_LABELS = {
    "subscriber": "Email Contact",
    "lead": "Lead",
    "marketingqualifiedlead": "Marketing Qualified Lead",
    "salesqualifiedlead": "Sales Qualified Lead",
    "opportunity": "Opportunity",
    "customer": "Customer",
}


# =========================================================================
# Helpers
# =========================================================================

def parse_ts(value):
    if not value:
        return None
    if isinstance(value, (int, float)):
        # epoch millis
        try:
            return dt.datetime.fromtimestamp(value / 1000.0, tz=dt.timezone.utc)
        except (ValueError, OSError, OverflowError):
            return None
    v = str(value).replace("Z", "+00:00")
    try:
        d = dt.datetime.fromisoformat(v)
    except ValueError:
        # Try date-only
        try:
            d = dt.datetime.fromisoformat(v[:10])
        except ValueError:
            return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=dt.timezone.utc)
    return d


def parse_date(value):
    d = parse_ts(value)
    return d.date() if d else None


def days_since(value, run_dt):
    d = parse_ts(value)
    if d is None:
        return None
    return (run_dt - d).days


def to_float_or_none(value):
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def clink(cid):
    return LINK_CONTACT.format(id=cid)


def dlink(did):
    return LINK_DEAL.format(id=did)


def colink(coid):
    return LINK_COMPANY.format(id=coid)


def md_link(text, url):
    return f"[{text}]({url})"


def pct(n, d):
    return 0.0 if not d else round(100.0 * n / d, 1)


def first_name(name):
    if not name:
        return "unassigned"
    return name.strip().split()[0].lower()


def delta(cur, prev):
    if prev is None:
        return f"{cur}"
    diff = cur - prev
    if diff > 0:
        return f"{cur} (+{diff})"
    if diff < 0:
        return f"{cur} ({diff})"
    return f"{cur} (=)"


def money(v):
    return f"${v:,.0f}"


def money_delta(cur, prev):
    if prev is None:
        return money(cur)
    diff = cur - prev
    sign = "+" if diff > 0 else ("" if diff == 0 else "")
    if diff == 0:
        return f"{money(cur)} (=)"
    return f"{money(cur)} ({'+' if diff > 0 else '-'}{abs(diff):,.0f})"


# =========================================================================
# Core computation
# =========================================================================

class Ctx:
    """Resolved context shared across sections."""
    def __init__(self, raw, run_date):
        self.raw = raw
        self.run_date = run_date
        self.run_dt = dt.datetime.combine(run_date, dt.time(), tzinfo=dt.timezone.utc)
        self.window_start = self.run_dt - dt.timedelta(days=WINDOW_DAYS)
        self.lead_status_map = raw.get("lead_status_map", {}) or {}
        self.owners = raw.get("owners", {}) or {}
        self.contacts = raw.get("contacts_b2b", []) or []
        self.sql_all = raw.get("sql_all_types", []) or []
        self.companies = raw.get("companies_b2b", []) or []
        self.deals = raw.get("deals_b2b", []) or []
        self.company_by_id = {str(c.get("id")): c for c in self.companies}

    # -- resolvers --
    def owner_name(self, owner_id):
        if not owner_id:
            return "Unassigned"
        return self.owners.get(str(owner_id)) or self.owners.get(owner_id) or "Unassigned"

    def status_label(self, value):
        if value is None or value == "":
            return ""
        return self.lead_status_map.get(str(value), str(value))

    def deal_stage_label(self, value):
        return DEALSTAGE_LABELS.get(str(value), str(value) if value else "Unknown")

    def is_new(self, createdate):
        d = parse_ts(createdate)
        return d is not None and d >= self.window_start

    def in_window(self, ts):
        d = parse_ts(ts)
        return d is not None and d >= self.window_start

    def in_q4(self, value):
        d = parse_date(value)
        if d is None:
            return False
        return dt.date.fromisoformat(Q4_START) <= d <= dt.date.fromisoformat(Q4_END)


def deal_usd(d):
    """USD value via amount_in_home_currency; None if empty/0 (-> flagged)."""
    v = to_float_or_none(d.get("amount_in_home_currency"))
    if v is None or v == 0:
        return None
    return v


def deal_is_open(ctx, d):
    stage = str(d.get("dealstage"))
    return stage not in ("closedwon", "closedlost")


def deal_changed_stage(ctx, d, prev_stage_by_deal):
    """Stage moved this week: date-entered-current-stage in window, or stage
    differs from last snapshot."""
    if ctx.in_window(d.get("hs_v2_date_entered_current_stage")):
        return True
    did = str(d.get("id"))
    if prev_stage_by_deal and did in prev_stage_by_deal:
        return prev_stage_by_deal[did] != str(d.get("dealstage"))
    return False


def bucket_owner(ctx, owner_id):
    """Return the sales-owner-block name: a SALES_OWNERS name, else Nicola."""
    name = ctx.owner_name(owner_id)
    if name in SALES_OWNERS:
        return name
    return NICOLA_NAME


# =========================================================================
# Guards
# =========================================================================

def run_guards(ctx):
    problems = []
    # Company query sanity: must be non-zero and must not look like the full
    # unfiltered set (we don't know the unfiltered count here, so only 0 check).
    if len(ctx.companies) == 0:
        problems.append("GUARD: companies_b2b returned 0 records.")
    if len(ctx.contacts) == 0:
        problems.append("GUARD: contacts_b2b returned 0 records.")
    # lead_status_map must cover every label used in VALID_STATUS_BY_LIFECYCLE
    # and SALES_WORKING_STATUSES.
    known_labels = set(ctx.lead_status_map.values())
    needed = set(SALES_WORKING_STATUSES)
    for labels in VALID_STATUS_BY_LIFECYCLE.values():
        needed.update(labels)
    # "Customer" / "New" etc. must exist as labels if used; flag missing.
    missing = sorted(l for l in needed if l not in known_labels)
    if missing:
        problems.append(
            "GUARD: lead_status_map is missing label(s) used in rules: "
            + ", ".join(missing)
        )
    return problems


# =========================================================================
# Sections
# =========================================================================

def compute(ctx, prev):
    """Compute every section's data structures. Returns a dict."""
    run_dt = ctx.run_dt
    prev_meta = (prev or {}).get("meta", {})
    prev_stage_by_deal = {
        str(k): str(v) for k, v in (prev or {}).get("deal_stage_by_id", {}).items()
    }
    prev_contact_state = (prev or {}).get("contact_state", {})  # id -> {lc, status}

    out = {}

    # ---- index deals by company and compute per-deal derived fields ----
    for d in ctx.deals:
        d["_usd"] = deal_usd(d)
        d["_open"] = deal_is_open(ctx, d)
        d["_stage_label"] = ctx.deal_stage_label(d.get("dealstage"))
        d["_owner"] = ctx.owner_name(d.get("owner_id"))
        d["_idle"] = days_since(d.get("notes_last_updated"), run_dt)

    # ---- index contacts ----
    for c in ctx.contacts:
        c["_owner"] = ctx.owner_name(c.get("owner_id"))
        c["_status_label"] = ctx.status_label(c.get("hs_lead_status"))
        c["_idle"] = days_since(c.get("notes_last_updated"), run_dt)
        c["_lc"] = c.get("lifecyclestage") or ""

    # =====================================================================
    # Q4 SCORECARD
    # =====================================================================
    q4_new = [d for d in ctx.deals if ctx.in_q4(d.get("createdate"))]
    q4_trial = [d for d in ctx.deals
                if ctx.in_q4(d.get("date_entered_trial")
                             or d.get("hs_v2_date_entered_presentationscheduled"))]
    q4_won = [d for d in ctx.deals
              if str(d.get("dealstage")) == "closedwon" and ctx.in_q4(d.get("closedate"))]

    weeks_elapsed = max(0.0, (ctx.run_date - dt.date.fromisoformat(Q4_START)).days / 7.0)
    weeks_elapsed = min(weeks_elapsed, Q4_WEEKS)

    def expected(target):
        return round(target * (weeks_elapsed / Q4_WEEKS))

    def owner_contrib(deals):
        agg = {}
        for d in deals:
            agg[d["_owner"]] = agg.get(d["_owner"], 0) + 1
        return dict(sorted(agg.items(), key=lambda kv: -kv[1]))

    scorecard = {
        "weeks_elapsed": round(weeks_elapsed, 1),
        "rows": [
            {"metric": "New deals", "actual": len(q4_new),
             "target": Q4_TARGETS["new_deals"], "expected": expected(Q4_TARGETS["new_deals"]),
             "contrib": owner_contrib(q4_new)},
            {"metric": "Entered trial", "actual": len(q4_trial),
             "target": Q4_TARGETS["entered_trial"], "expected": expected(Q4_TARGETS["entered_trial"]),
             "contrib": owner_contrib(q4_trial)},
            {"metric": "Closed won", "actual": len(q4_won),
             "target": Q4_TARGETS["closed_won"], "expected": expected(Q4_TARGETS["closed_won"]),
             "contrib": owner_contrib(q4_won)},
        ],
    }
    for r in scorecard["rows"]:
        r["status"] = "✅" if r["actual"] >= r["expected"] else "⚠️"
        prev_actual = ((prev_meta.get("scorecard") or {}).get(r["metric"]))
        r["prev"] = prev_actual

    # =====================================================================
    # SECTION 1 — CURRENT PIPELINE STATUS
    # =====================================================================
    open_deals = [d for d in ctx.deals if d["_open"]]
    closed_won = [d for d in ctx.deals if str(d.get("dealstage")) == "closedwon"]
    closed_lost = [d for d in ctx.deals if str(d.get("dealstage")) == "closedlost"]

    # 1.1 by stage
    s11 = []
    for stage in STAGE_ORDER:
        ds = [d for d in open_deals if d["_stage_label"] == stage]
        usд = sum((d["_usd"] or 0) for d in ds)
        idles = sorted(d["_idle"] for d in ds if d["_idle"] is not None)
        median_idle = idles[len(idles) // 2] if idles else None
        idle14 = sum(1 for d in ds if d["_idle"] is not None and d["_idle"] >= QTB_STALE_DAYS)
        s11.append({"stage": stage, "qty": len(ds), "usd": usд,
                    "median_idle": median_idle, "idle14": idle14})
    open_qty = sum(r["qty"] for r in s11)
    open_usd = sum(r["usd"] for r in s11)

    # 1.2 by owner
    by_owner = {}
    for d in open_deals:
        e = by_owner.setdefault(d["_owner"], {"qty": 0, "usd": 0.0})
        e["qty"] += 1
        e["usd"] += (d["_usd"] or 0)
    s12 = sorted(
        [{"owner": o, **v} for o, v in by_owner.items()],
        key=lambda x: -x["usd"],
    )
    # concentration: largest single open deal and largest owner share
    biggest_deal = max(open_deals, key=lambda d: (d["_usd"] or 0), default=None)
    top_owner_share = (s12[0]["usd"] / open_usd * 100) if (s12 and open_usd) else 0
    biggest_deal_share = ((biggest_deal["_usd"] or 0) / open_usd * 100) if (biggest_deal and open_usd) else 0

    # 1.3 moved / updated this week
    moved, updated = [], []
    for d in ctx.deals:
        did = str(d.get("id"))
        prev_stage = prev_stage_by_deal.get(did)
        stage_moved = ctx.in_window(d.get("hs_v2_date_entered_current_stage")) or (
            prev_stage is not None and prev_stage != str(d.get("dealstage"))
        )
        if stage_moved:
            moved.append({
                "id": did, "name": d.get("dealname", ""), "owner": d["_owner"],
                "stage": d["_stage_label"], "usd": d["_usd"],
                "prev_stage": ctx.deal_stage_label(prev_stage) if prev_stage else "(new/unknown)",
                "last": (d.get("notes_last_updated") or "")[:10],
            })
        elif ctx.in_window(d.get("hs_lastmodifieddate")):
            updated.append({
                "id": did, "name": d.get("dealname", ""), "owner": d["_owner"],
                "stage": d["_stage_label"], "usd": d["_usd"],
                "last": (d.get("notes_last_updated") or "")[:10],
            })

    # =====================================================================
    # SECTION 2 — NEW PIPELINE STATUS
    # =====================================================================
    # 2.1 new companies (7d) by owner
    new_companies = [c for c in ctx.companies if ctx.is_new(c.get("createdate"))]
    nc_by_owner = {}
    for c in new_companies:
        o = ctx.owner_name(c.get("owner_id"))
        nc_by_owner.setdefault(o, []).append(c)
    new_companies_no_owner = [c for c in new_companies
                              if ctx.owner_name(c.get("owner_id")) == "Unassigned"]

    # 2.2 new contacts on existing vs new accounts
    new_contacts = [c for c in ctx.contacts if ctx.is_new(c.get("createdate"))]
    on_existing, on_new = [], []
    for c in new_contacts:
        comp = ctx.company_by_id.get(str(c.get("associatedcompanyid"))) if c.get("associatedcompanyid") else None
        if comp is not None and ctx.is_new(comp.get("createdate")):
            on_new.append(c)
        elif comp is not None:
            on_existing.append(c)
        else:
            # orphan or company not in B2B set -> treat as not-on-existing for 2.2
            pass
    # group on_existing by owner then lifecycle
    s22 = {}
    for c in on_existing:
        o = ctx.owner_name(c.get("owner_id"))
        lc = c["_lc"]
        s22.setdefault(o, {}).setdefault(lc, []).append(c)

    # 2.3 SQLs by owner (CONTACTS only, lifecycle=salesqualifiedlead)
    sql_contacts = [c for c in ctx.contacts if c["_lc"] == "salesqualifiedlead"]
    s23 = {}
    for c in sql_contacts:
        o = ctx.owner_name(c.get("owner_id"))
        e = s23.setdefault(o, {"qty": 0, "idle30": 0, "idle60": 0})
        e["qty"] += 1
        idle = c["_idle"]
        if idle is None or idle >= 30:
            e["idle30"] += 1
        if idle is None or idle >= 60:
            e["idle60"] += 1
    sql_total = len(sql_contacts)
    sql_untouched30 = sum(1 for c in sql_contacts if c["_idle"] is None or c["_idle"] >= 30)

    # =====================================================================
    # SECTION 3 — ADMIN / DATA-HYGIENE
    # =====================================================================
    # 3A companies missing owner/name
    s3a = []
    for c in ctx.companies:
        o = ctx.owner_name(c.get("owner_id"))
        name = c.get("name")
        if o == "Unassigned" or not name:
            s3a.append({
                "id": str(c.get("id")), "created": (c.get("createdate") or "")[:10],
                "owner": "none" if o == "Unassigned" else o,
                "name": name or "blank",
                "source": c.get("original_source") or "—",
                "created_by": c.get("created_by") or "—",
            })

    # 3B deal hygiene (open deals)
    s3b_usd = [d for d in open_deals if d["_usd"] is None]
    s3b_idle = [d for d in open_deals if d["_idle"] is not None and d["_idle"] >= DEAL_IDLE_DAYS]
    s3b_pastclose = [d for d in open_deals
                     if parse_date(d.get("closedate")) and parse_date(d.get("closedate")) < ctx.run_date]
    s3b_noowner = [d for d in open_deals if d["_owner"] == "Unassigned"]

    # 3C miscategorised: SALES_WORKING_STATUSES label but lifecycle too early
    early_lc = {"subscriber", "lead", "marketingqualifiedlead"}
    s3c = [c for c in ctx.contacts
           if c["_status_label"] in SALES_WORKING_STATUSES and c["_lc"] in early_lc]
    s3c_new_or_mod = [c for c in s3c
                      if ctx.in_window(c.get("createdate")) or ctx.in_window(c.get("hs_lastmodifieddate"))]

    # 3D status mismatches
    s3d = []
    for c in ctx.contacts:
        lc = c["_lc"]
        status = c["_status_label"]
        valid = VALID_STATUS_BY_LIFECYCLE.get(lc)
        expected_status = None
        bad = False
        if valid is not None:
            if status not in valid:
                bad = True
                expected_status = " / ".join(valid)
        # blank status at SQL or beyond
        if lc in ("salesqualifiedlead", "opportunity", "customer") and not status:
            bad = True
            expected_status = " / ".join(VALID_STATUS_BY_LIFECYCLE.get(lc, []))
        # Opportunity deal-count rules
        if lc == "opportunity":
            ndeals = to_float_or_none(c.get("num_associated_deals")) or 0
            if status == "In Progress" and ndeals > 0:
                bad = True
                expected_status = "Qualified (has deals)"
            elif status == "Qualified" and ndeals == 0:
                bad = True
                expected_status = "In Progress (0 deals)"
        if bad:
            s3d.append({
                "id": str(c.get("id")), "name": c.get("name", ""), "owner": c["_owner"],
                "lc": LIFECYCLE_LABELS.get(lc, lc or "blank"),
                "status": status or "(blank)",
                "expected": expected_status or "—",
            })
    s3d_opp_cust = [r for r in s3d if r["lc"] in (
        LIFECYCLE_LABELS["opportunity"], LIFECYCLE_LABELS["customer"])]

    # 3E orphan new contacts (no associated company)
    s3e = [c for c in new_contacts if not c.get("associatedcompanyid")]

    # 3F lost-deal leftovers: Opportunity contacts whose associated deals are ALL closed lost
    deals_by_company = {}
    for d in ctx.deals:
        deals_by_company.setdefault(str(d.get("company_id")), []).append(d)
    s3f = []
    for c in ctx.contacts:
        if c["_lc"] != "opportunity":
            continue
        comp_id = str(c.get("associatedcompanyid"))
        cdeals = deals_by_company.get(comp_id, [])
        if not cdeals:
            continue
        stages = {str(d.get("dealstage")) for d in cdeals}
        if stages and stages.issubset({"closedlost"}):
            s3f.append(c)

    # 3G MQL follow-up
    s3g = []
    for c in ctx.contacts:
        if c["_status_label"] != "MQL" and c["_lc"] != "marketingqualifiedlead":
            continue
        is_mql = c["_lc"] == "marketingqualifiedlead" or c["_status_label"] == "MQL"
        if not is_mql:
            continue
        entered = c.get("date_entered_mql")
        since_entered = days_since(entered, run_dt)
        no_activity = c["_idle"] is None or c["_idle"] >= MQL_FOLLOWUP_DAYS
        no_owner = c["_owner"] == "Unassigned"
        if (since_entered is not None and since_entered >= MQL_FOLLOWUP_DAYS and no_activity) or no_owner:
            s3g.append({"c": c, "no_owner": no_owner})

    # 3H won but not customer
    won_company_ids = {str(d.get("company_id")) for d in closed_won}
    s3h = []
    for c in ctx.companies:
        if str(c.get("id")) in won_company_ids:
            ctype = (c.get("company_customer_type") or c.get("lifecyclestage") or "").lower()
            # "Prospect" vs "Customer" on the company customer-type field
            if "customer" not in ctype:
                s3h.append(c)

    # =====================================================================
    # SECTION 4 — RECYCLER HEALTH
    # =====================================================================
    def recycler_trigger(c):
        if c["_lc"] != "salesqualifiedlead":
            return False
        idle = c["_idle"]
        if idle is not None and idle > RECYCLE_DAYS:
            return True
        if idle is None:
            created = days_since(c.get("createdate"), run_dt)
            if created is not None and created > RECYCLE_DAYS:
                return True
        return False

    s4a = [c for c in ctx.contacts if recycler_trigger(c)]
    # non-B2B SQLs meeting trigger (should be impossible)
    s4a_nonb2b = []
    for c in ctx.sql_all:
        ct = (c.get("customer_type") or "").upper()
        if ct == "B2B":
            continue
        idle = days_since(c.get("notes_last_updated"), run_dt)
        trig = (idle is not None and idle > RECYCLE_DAYS) or (
            idle is None and (days_since(c.get("createdate"), run_dt) or 0) > RECYCLE_DAYS)
        if trig:
            s4a_nonb2b.append(c)

    # 4C recycled this week
    s4c = [c for c in ctx.contacts if ctx.in_window(c.get("recycled_date"))]
    s4c_still_sql = [c for c in s4c if c["_lc"] == "salesqualifiedlead"]

    # 4D stuck recycles + re-promotions
    s4d_stuck, s4d_repromo = [], []
    for c in ctx.contacts:
        rec = parse_ts(c.get("recycled_date"))
        if rec is None:
            continue
        if c["_lc"] != "salesqualifiedlead":
            continue
        dsql = parse_ts(c.get("date_entered_sql"))
        if dsql is not None and dsql < rec:
            s4d_stuck.append(c)
        elif dsql is not None and dsql > rec:
            s4d_repromo.append(c)

    # =====================================================================
    # SECTION 6 — WORKFLOW FIRING CHECKS
    # =====================================================================
    # Meeting Booked > Contacted: no "Contacted" at Email Contact/Lead/MQL
    wf_meeting = [c for c in ctx.contacts
                  if c["_status_label"] == "Contacted"
                  and c["_lc"] in ("subscriber", "lead", "marketingqualifiedlead")]
    # Deal required fields: open deals created this week with empty/zero USD
    wf_dealreq = [d for d in open_deals
                  if ctx.in_window(d.get("createdate")) and d["_usd"] is None]
    # Deal Associated > Qualified: Opportunity + In Progress with deals>0
    wf_dealassoc = []
    for c in ctx.contacts:
        if c["_lc"] == "opportunity" and c["_status_label"] == "In Progress":
            if (to_float_or_none(c.get("num_associated_deals")) or 0) > 0:
                wf_dealassoc.append(c)

    workflows = [
        {"name": "Sales Activity > Lead Status",
         "healthy": len(s3c_new_or_mod) == 0, "offenders": s3c_new_or_mod, "kind": "contact"},
        {"name": "Meeting Booked > Contacted",
         "healthy": len(wf_meeting) == 0, "offenders": wf_meeting, "kind": "contact"},
        {"name": "Stale SQL Recycler",
         "healthy": (recycler_overdue_count(ctx, s4a) == 0) and (len(s4d_stuck) == 0),
         "offenders": s4d_stuck, "kind": "contact"},
        {"name": "Lifecycle > Lead Status Sync",
         "healthy": len(s3d_opp_cust) == 0, "offenders": s3d_opp_cust, "kind": "row"},
        {"name": "Deal Associated > Qualified",
         "healthy": len(wf_dealassoc) == 0, "offenders": wf_dealassoc, "kind": "contact"},
        {"name": "Deal required fields",
         "healthy": len(wf_dealreq) == 0, "offenders": wf_dealreq, "kind": "deal"},
    ]
    for w in workflows:
        w["status"] = "✅" if w["healthy"] else "⚠️"

    # =====================================================================
    # SECTION 5a — contact state diff vs last week
    # =====================================================================
    changed = []
    for c in ctx.contacts:
        cid = str(c.get("id"))
        prev_s = prev_contact_state.get(cid)
        if not prev_s:
            continue
        old_lc, old_st = prev_s.get("lc"), prev_s.get("status")
        new_lc, new_st = c["_lc"], c.get("hs_lead_status")
        if old_lc != new_lc or old_st != new_st:
            changed.append({
                "c": c,
                "old_lc": LIFECYCLE_LABELS.get(old_lc, old_lc or "blank"),
                "new_lc": LIFECYCLE_LABELS.get(new_lc, new_lc or "blank"),
                "old_st": ctx.status_label(old_st) or "(blank)",
                "new_st": c["_status_label"] or "(blank)",
            })

    # ---- headline deltas (vs prev meta) ----
    headline = {
        "moved_count": len(moved),
        "open_idle14_pct": pct(sum(1 for d in open_deals if d["_idle"] is not None and d["_idle"] >= QTB_STALE_DAYS), len(open_deals)),
        "sql_untouched30_pct": pct(sql_untouched30, sql_total),
        "miscat": len(s3c),
        "mismatch": len(s3d),
        "stuck": len(s4d_stuck),
        "pastclose": len(s3b_pastclose),
        "missing_usd": len(s3b_usd),
        "new_no_owner": len(new_companies_no_owner),
        "recycled_week": len(s4c),
    }

    out.update(dict(
        scorecard=scorecard,
        open_deals=open_deals, closed_won=closed_won, closed_lost=closed_lost,
        s11=s11, open_qty=open_qty, open_usd=open_usd,
        s12=s12, biggest_deal=biggest_deal, top_owner_share=top_owner_share,
        biggest_deal_share=biggest_deal_share,
        moved=moved, updated=updated,
        new_companies=new_companies, nc_by_owner=nc_by_owner,
        new_companies_no_owner=new_companies_no_owner,
        on_existing=on_existing, on_new=on_new, s22=s22,
        sql_contacts=sql_contacts, s23=s23, sql_total=sql_total,
        sql_untouched30=sql_untouched30,
        s3a=s3a, s3b_usd=s3b_usd, s3b_idle=s3b_idle, s3b_pastclose=s3b_pastclose,
        s3b_noowner=s3b_noowner, s3c=s3c, s3c_new_or_mod=s3c_new_or_mod,
        s3d=s3d, s3d_opp_cust=s3d_opp_cust, s3e=s3e, s3f=s3f, s3g=s3g, s3h=s3h,
        s4a=s4a, s4a_nonb2b=s4a_nonb2b, s4c=s4c, s4c_still_sql=s4c_still_sql,
        s4d_stuck=s4d_stuck, s4d_repromo=s4d_repromo,
        workflows=workflows, wf_meeting=wf_meeting, wf_dealreq=wf_dealreq,
        wf_dealassoc=wf_dealassoc,
        changed=changed, headline=headline,
    ))
    return out


def recycler_overdue_count(ctx, s4a):
    """After the claim window, matches older than 1 day past threshold."""
    if ctx.run_date <= dt.date.fromisoformat(CLAIM_WINDOW_RUN):
        return 0  # held backlog, reported as info
    count = 0
    for c in s4a:
        idle = c.get("_idle")
        if idle is None:
            created = days_since(c.get("createdate"), ctx.run_dt)
            if created is not None and created > RECYCLE_DAYS + 1:
                count += 1
        elif idle > RECYCLE_DAYS + 1:
            count += 1
    return count


# =========================================================================
# Report rendering
# =========================================================================

def render_report(ctx, R, prev):
    date = ctx.run_date.isoformat()
    prev_meta = (prev or {}).get("meta", {})
    ph = prev_meta.get("headline", {}) if prev_meta else {}
    A = []
    w = A.append

    w(f"# Brahmarsive Weekly Pipeline & MQL Health — {date}")
    w("")
    w(f"*B2B only. Contact counts from the CONTACT object; pipeline value from "
      f"DEALS (USD via `amount_in_home_currency`). Generated "
      f"{ctx.raw.get('generated_at','')}.*")
    w("")
    if prev:
        w(f"*Week-on-week deltas vs previous snapshot (`{prev.get('run_date')}`).*")
    else:
        w("*No prior snapshot — week-on-week comparison starts next run.*")
    w("")

    # ---- Q4 SCORECARD ----
    sc = R["scorecard"]
    w(f"## Q4 Scorecard  —  {Q4_START} to {date}  ({sc['weeks_elapsed']} of {Q4_WEEKS} weeks elapsed)")
    w("")
    w("| Metric | Definition | Actual | Target | Expected by now | Status |")
    w("|--------|------------|-------:|-------:|----------------:|:------:|")
    defs = {
        "New deals": "deals created in Q4",
        "Entered trial": "entered Discovery & Trial in Q4 (cumulative)",
        "Closed won": "closedwon with closedate in Q4",
    }
    for r in sc["rows"]:
        d = delta(r["actual"], r["prev"])
        w(f"| {r['metric']} | {defs[r['metric']]} | {d} | {r['target']} | {r['expected']} | {r['status']} |")
    w("")
    for r in sc["rows"]:
        contrib = ", ".join(f"{o}: {n}" for o, n in r["contrib"].items()) or "—"
        wow = ""
        if r["prev"] is not None:
            diff = r["actual"] - r["prev"]
            wow = f" · WoW {'+' if diff>=0 else ''}{diff}"
        w(f"- **{r['metric']}** by owner: {contrib}{wow}")
    w("")

    # ---- HEADLINE FLAGS ----
    h = R["headline"]
    wf_warn = [x["name"] for x in R["workflows"] if not x["healthy"]]
    w("## 🔔 Headline Flags")
    w("")
    wf_summary = "✅ all 6 healthy" if not wf_warn else f"⚠️ {len(wf_warn)} firing issue(s): " + ", ".join(wf_warn)
    w(f"- **Workflow checks:** {wf_summary}")
    w(f"- **Deals that changed stage this week:** {delta(h['moved_count'], ph.get('moved_count'))}")
    w(f"- **Open deals idle {QTB_STALE_DAYS}+d:** {h['open_idle14_pct']}%"
      + (f" (was {ph['open_idle14_pct']}%)" if ph.get('open_idle14_pct') is not None else ""))
    w(f"- **SQLs untouched 30+d:** {h['sql_untouched30_pct']}%"
      + (f" (was {ph['sql_untouched30_pct']}%)" if ph.get('sql_untouched30_pct') is not None else ""))
    w(f"- **Miscategorised leads (3C):** {delta(h['miscat'], ph.get('miscat'))}")
    w(f"- **Status mismatches (3D):** {delta(h['mismatch'], ph.get('mismatch'))}")
    w(f"- **Stuck recycles (4D):** {delta(h['stuck'], ph.get('stuck'))}")
    w(f"- **Deals past close date:** {delta(h['pastclose'], ph.get('pastclose'))}")
    w(f"- **Deals missing/zero USD:** {delta(h['missing_usd'], ph.get('missing_usd'))}")
    w(f"- **New accounts with no owner:** {delta(h['new_no_owner'], ph.get('new_no_owner'))}")
    w(f"- **Recycled this week:** {delta(h['recycled_week'], ph.get('recycled_week'))}")
    w("")

    # ---- SECTION 1 ----
    w("## Section 1 — Current Pipeline Status")
    w("")
    w("### 1.1 Open pipeline by stage")
    w("")
    w("| Stage | Deals | Total USD | Median days idle | Idle ≥14d |")
    w("|-------|------:|----------:|-----------------:|----------:|")
    for r in R["s11"]:
        mi = "—" if r["median_idle"] is None else f"{r['median_idle']}d"
        w(f"| {r['stage']} | {r['qty']} | {money(r['usd'])} | {mi} | {r['idle14']} |")
    w(f"| **Open subtotal** | **{R['open_qty']}** | **{money(R['open_usd'])}** | | |")
    w("")
    w(f"*Reference (not in open subtotal):* Closed Won — {len(R['closed_won'])} deals, "
      f"{money(sum((d['_usd'] or 0) for d in R['closed_won']))}; "
      f"Closed Lost — {len(R['closed_lost'])} deals.")
    w("")

    w("### 1.2 Open pipeline by sales owner")
    w("")
    w("| Owner | Open deals | Total open USD |")
    w("|-------|-----------:|---------------:|")
    for r in R["s12"]:
        w(f"| {r['owner']} | {r['qty']} | {money(r['usd'])} |")
    w("")
    if R["s12"]:
        bd = R["biggest_deal"]
        concs = []
        if R["top_owner_share"] >= 40:
            concs.append(f"{R['s12'][0]['owner']} holds {R['top_owner_share']:.0f}% of open value")
        if bd is not None and R["biggest_deal_share"] >= 25:
            concs.append(f"single deal \"{bd.get('dealname','')}\" ({money(bd['_usd'] or 0)}) "
                         f"is {R['biggest_deal_share']:.0f}% of open value")
        if concs:
            w(f"> ⚠️ **Concentration:** " + "; ".join(concs) + ".")
            w("")

    w("### 1.3 Updated / moved in the last 7 days")
    w("")
    if R["moved"]:
        w("**Stage moved** (real progression):")
        w("")
        w("| Deal | Owner | Prev → Current | USD | Last activity |")
        w("|------|-------|----------------|----:|---------------|")
        for d in sorted(R["moved"], key=lambda x: -(x["usd"] or 0)):
            usd = money(d["usd"]) if d["usd"] is not None else "⚠️ none"
            w(f"| {md_link(d['name'] or '(no name)', dlink(d['id']))} | {d['owner']} | "
              f"{d['prev_stage']} → {d['stage']} | {usd} | {d['last'] or '—'} |")
        w("")
    else:
        w("- No deals changed stage this week.")
        w("")
    if R["updated"]:
        w("**Updated** (field change, no stage move):")
        w("")
        w("| Deal | Owner | Stage | USD | Last activity |")
        w("|------|-------|-------|----:|---------------|")
        for d in sorted(R["updated"], key=lambda x: -(x["usd"] or 0)):
            usd = money(d["usd"]) if d["usd"] is not None else "⚠️ none"
            w(f"| {md_link(d['name'] or '(no name)', dlink(d['id']))} | {d['owner']} | "
              f"{d['stage']} | {usd} | {d['last'] or '—'} |")
        w("")

    # ---- SECTION 2 ----
    w("## Section 2 — New Pipeline Status")
    w("")
    w("### 2.1 New companies (last 7 days) by owner")
    w("")
    if R["new_companies"]:
        for o, comps in sorted(R["nc_by_owner"].items()):
            flag = " ⚠️ no owner" if o == "Unassigned" else ""
            w(f"- **{o}**{flag}: {len(comps)} — " +
              ", ".join(md_link(c.get('name') or '(blank)', colink(c.get('id'))) for c in comps))
        w("")
    else:
        w("- No new companies this week.")
        w("")

    w("### 2.2 New contacts on existing companies (last 7 days)")
    w("")
    if R["on_existing"]:
        for o in sorted(R["s22"]):
            w(f"- **{o}**:")
            for lc, cs in sorted(R["s22"][o].items()):
                names = ", ".join(md_link(c.get('name') or c.get('id'), clink(c.get('id'))) for c in cs)
                w(f"  - {LIFECYCLE_LABELS.get(lc, lc or 'blank')}: {len(cs)} — {names}")
        w("")
    else:
        w("- No new contacts on existing companies this week.")
        w("")
    w(f"*New contacts on NEW accounts (company also created this week): {len(R['on_new'])}.*")
    w("")

    w("### 2.3 SQLs by sales owner (contacts only — the true SQL total)")
    w("")
    w("| Owner | SQLs | Not touched 30+d | Not touched 60+d |")
    w("|-------|-----:|-----------------:|-----------------:|")
    for o in sorted(R["s23"], key=lambda k: -R["s23"][k]["qty"]):
        e = R["s23"][o]
        w(f"| {o} | {e['qty']} | {e['idle30']} | {e['idle60']} |")
    tot30 = sum(e["idle30"] for e in R["s23"].values())
    tot60 = sum(e["idle60"] for e in R["s23"].values())
    w(f"| **Total** | **{R['sql_total']}** | **{tot30}** | **{tot60}** |")
    w("")

    # ---- SECTION 3 ----
    w("## Section 3 — Admin / Data-Hygiene Worklist")
    w("")
    w("### 3A Companies to complete (missing owner and/or name) — owner: Nicola")
    w("")
    if R["s3a"]:
        w("| Company | Created | Owner | Name | Source | Created by |")
        w("|---------|---------|-------|------|--------|-----------|")
        for r in R["s3a"]:
            w(f"| {md_link(r['id'], colink(r['id']))} | {r['created'] or '—'} | {r['owner']} | "
              f"{r['name']} | {r['source']} | {r['created_by']} |")
    else:
        w("- None.")
    w("")

    w("### 3B Deal hygiene (open B2B deals)")
    w("")
    _deal_tbl(w, "(i) USD empty or 0", R["s3b_usd"])
    _deal_tbl(w, f"(ii) Idle {DEAL_IDLE_DAYS}+ days", R["s3b_idle"])
    _deal_tbl(w, "(iii) Close date in the past", R["s3b_pastclose"])
    _deal_tbl(w, "(iv) No deal owner", R["s3b_noowner"])

    w("### 3C Miscategorised leads (sales working status but lifecycle too early)")
    w("")
    _contact_by_owner(w, ctx, R["s3c"], extra=lambda c: f"{c['_status_label']} @ {LIFECYCLE_LABELS.get(c['_lc'], c['_lc'])}")

    w("### 3D Status mismatches")
    w("")
    if R["s3d"]:
        by_o = {}
        for r in R["s3d"]:
            by_o.setdefault(r["owner"], []).append(r)
        for o in sorted(by_o):
            w(f"- **{o}** ({len(by_o[o])}):")
            for r in by_o[o]:
                w(f"  - {md_link(r['name'] or r['id'], clink(r['id']))} — {r['lc']} / "
                  f"status *{r['status']}* → expected *{r['expected']}*")
        w("")
    else:
        w("- None.")
        w("")

    w("### 3E Orphan contacts (new 7d, no associated company)")
    w("")
    if R["s3e"]:
        w(f"Count: **{len(R['s3e'])}**")
        _contact_by_owner(w, ctx, R["s3e"])
    else:
        w("- None.")
        w("")

    w("### 3F Lost-deal leftovers (Opportunity, all associated deals closed lost)")
    w("")
    if R["s3f"]:
        _contact_by_owner(w, ctx, R["s3f"])
    else:
        w("- None.")
        w("")

    w("### 3G MQL follow-up")
    w("")
    if R["s3g"]:
        by_o = {}
        for item in R["s3g"]:
            by_o.setdefault(item["c"]["_owner"], []).append(item)
        for o in sorted(by_o):
            w(f"- **{o}** ({len(by_o[o])}):")
            for item in by_o[o]:
                c = item["c"]
                tag = " [no owner]" if item["no_owner"] else ""
                w(f"  - {md_link(c.get('name') or c.get('id'), clink(c.get('id')))}{tag}")
        w("")
    else:
        w("- None.")
        w("")

    w("### 3H Won but not Customer (company still Prospect)")
    w("")
    if R["s3h"]:
        for c in R["s3h"]:
            w(f"- {md_link(c.get('name') or c.get('id'), colink(c.get('id')))}")
        w("")
    else:
        w("- None.")
        w("")

    # ---- SECTION 4 ----
    w("## Section 4 — Recycler Health Check")
    w("")
    w("### 4A Trigger match now (B2B SQLs: last activity >90d, or no activity & created >90d)")
    w("")
    in_claim = ctx.run_date <= dt.date.fromisoformat(CLAIM_WINDOW_RUN)
    if R["s4a"]:
        if in_claim:
            w(f"*Held backlog (info — claim window open through {CLAIM_WINDOW_RUN}):* **{len(R['s4a'])}** contacts.")
        else:
            overdue = recycler_overdue_count(ctx, R["s4a"])
            lvl = "⚠️ ALERT" if overdue else "info"
            w(f"*{lvl}:* **{len(R['s4a'])}** match; **{overdue}** overdue (>1d past threshold → recycler not firing).")
        w("")
        _contact_by_owner(w, ctx, R["s4a"], extra=lambda c: f"idle {c['_idle']}d" if c['_idle'] is not None else "no activity")
    else:
        w("- ✅ No contacts meet the recycle trigger.")
        w("")
    if R["s4a_nonb2b"]:
        w(f"> ⚠️ **ALERT:** {len(R['s4a_nonb2b'])} NON-B2B SQL(s) meet the trigger — B2B filter may be broken.")
        w("")

    w("### 4C Recycled this week")
    w("")
    if R["s4c"]:
        _contact_by_owner(w, ctx, R["s4c"])
        if R["s4c_still_sql"]:
            w(f"> ⚠️ {len(R['s4c_still_sql'])} recycled contact(s) still at SQL → see 4D.")
            w("")
    else:
        w("- None recycled this week.")
        w("")

    w("### 4D Stuck recycles / Re-promotions")
    w("")
    if R["s4d_stuck"]:
        w(f"> ⚠️ **ALERT — {len(R['s4d_stuck'])} stuck** (recycled_date set, still SQL, move to MQL failed):")
        _contact_by_owner(w, ctx, R["s4d_stuck"])
    else:
        w("- ✅ No stuck recycles.")
        w("")
    if R["s4d_repromo"]:
        w(f"*Re-promotions (info — sales re-engaged after recycle): {len(R['s4d_repromo'])}.*")
        w("")

    # ---- SECTION 5 ----
    w("## Section 5 — Owner Action Lists")
    w("")
    for owner in SALES_OWNERS + [NICOLA_NAME]:
        block = render_owner_block(ctx, R, owner)
        if block:
            w(block)

    # ---- SECTION 6 ----
    w("## Section 6 — Workflow Firing Checks (\"built ≠ working\")")
    w("")
    w("| Workflow | Status |")
    w("|----------|:------:|")
    for wf in R["workflows"]:
        w(f"| {wf['name']} | {wf['status']} |")
    w("")
    for wf in R["workflows"]:
        if not wf["healthy"] and wf["offenders"]:
            w(f"**⚠️ {wf['name']}** — offending records:")
            for o in wf["offenders"]:
                if wf["kind"] == "deal":
                    w(f"- {md_link(o.get('dealname') or o.get('id'), dlink(str(o.get('id'))))}")
                elif wf["kind"] == "row":
                    w(f"- {md_link(o.get('name') or o.get('id'), clink(o.get('id')))}")
                else:
                    w(f"- {md_link(o.get('name') or o.get('id'), clink(str(o.get('id'))))}")
            w("")

    w("---")
    w(f"*Snapshot: `snapshots/{date}.json` · Report: `reports/{date}.md`*")
    w("")
    return "\n".join(A)


def _deal_tbl(w, title, deals):
    w(f"**{title}** ({len(deals)})")
    w("")
    if not deals:
        w("- None.")
        w("")
        return
    w("| Deal | Stage | Owner | USD | Last activity | Close date |")
    w("|------|-------|-------|----:|---------------|-----------|")
    for d in sorted(deals, key=lambda x: -(x["_usd"] or 0)):
        usd = money(d["_usd"]) if d["_usd"] is not None else "⚠️ none"
        la = (d.get("notes_last_updated") or "")[:10] or "—"
        cd = (d.get("closedate") or "")[:10] or "—"
        w(f"| {md_link(d.get('dealname') or '(no name)', dlink(str(d.get('id'))))} | "
          f"{d['_stage_label']} | {d['_owner']} | {usd} | {la} | {cd} |")
    w("")


def _contact_by_owner(w, ctx, contacts, extra=None):
    if not contacts:
        w("- None.")
        w("")
        return
    by_o = {}
    for c in contacts:
        by_o.setdefault(c["_owner"], []).append(c)
    for o in sorted(by_o):
        w(f"- **{o}** ({len(by_o[o])}):")
        for c in by_o[o]:
            tail = f" — {extra(c)}" if extra else ""
            w(f"  - {md_link(c.get('name') or c.get('id'), clink(str(c.get('id'))))}{tail}")
    w("")


def render_owner_block(ctx, R, owner):
    """Build one owner's Section 5 block. Returns markdown string or ''."""
    is_nicola = owner == NICOLA_NAME

    def mine_contacts(lst):
        if is_nicola:
            return [c for c in lst if bucket_owner(ctx, c.get("owner_id")) == NICOLA_NAME]
        return [c for c in lst if c.get("_owner") == owner]

    def mine_deals(lst):
        if is_nicola:
            return [d for d in lst if bucket_owner(ctx, d.get("owner_id")) == NICOLA_NAME]
        return [d for d in lst if d.get("_owner") == owner]

    parts = []
    P = parts.append

    # a. records changed this week
    changed = [ch for ch in R["changed"]
               if (bucket_owner(ctx, ch["c"].get("owner_id")) == NICOLA_NAME) == is_nicola
               and (is_nicola or ch["c"]["_owner"] == owner)]
    # b. recycling in next 15 days
    warn = []
    for c in mine_contacts(ctx.contacts):
        if c["_lc"] != "salesqualifiedlead":
            continue
        idle = c["_idle"]
        if idle is not None and RECYCLE_WARN_DAYS <= idle < RECYCLE_DAYS:
            warn.append(c)
        elif idle is None:
            created = days_since(c.get("createdate"), ctx.run_dt)
            if created is not None and RECYCLE_WARN_DAYS <= created < RECYCLE_DAYS:
                warn.append(c)
    # c. claim window
    claim = mine_contacts(R["s4a"]) if ctx.run_date.isoformat() == CLAIM_WINDOW_RUN else []
    # d. recycled this week
    recycled = mine_contacts(R["s4c"])
    # e. deals needing attention (3B i/ii/iii)
    deals_att = []
    seen = set()
    for d in mine_deals(R["s3b_usd"] + R["s3b_idle"] + R["s3b_pastclose"]):
        if str(d.get("id")) not in seen:
            seen.add(str(d.get("id")))
            deals_att.append(d)
    # f. data fixes 3C,3D,3E,4D
    fixes = mine_contacts(R["s3c"] + R["s3e"] + R["s4d_stuck"])
    fixes_3d = [r for r in R["s3d"]
                if (bucket_owner_name(ctx, r["owner"]) == NICOLA_NAME) == is_nicola
                and (is_nicola or r["owner"] == owner)]

    has_content = any([changed, warn, claim, recycled, deals_att, fixes, fixes_3d])
    extra_nicola = is_nicola and (R["s3a"] or R["s3h"])
    if not has_content and not extra_nicola:
        return ""

    P(f"### {owner}" + (" (+ unassigned / non-sales owners)" if is_nicola else ""))
    P("")

    if changed:
        P("**a. Your records changed this week** — review; flag anything wrong.")
        P("")
        for ch in changed:
            c = ch["c"]
            P(f"- {md_link(c.get('name') or c.get('id'), clink(str(c.get('id'))))}: "
              f"{ch['old_lc']}/{ch['old_st']} → {ch['new_lc']}/{ch['new_st']}")
        P("")
    if warn:
        P("**b. Recycling in the next 15 days** — log activity now or they return to marketing.")
        P("")
        for c in warn:
            idle = f"idle {c['_idle']}d" if c["_idle"] is not None else "no activity"
            P(f"- {md_link(c.get('name') or c.get('id'), clink(str(c.get('id'))))} — {idle}")
        P("")
    if claim:
        P(f"**c. CLAIM WINDOW** — to keep a contact, log an activity (call, email or note) "
          f"by Fri 16 Oct. Any still without activity after that will be recycled to marketing.")
        P("")
        for c in claim:
            P(f"- {md_link(c.get('name') or c.get('id'), clink(str(c.get('id'))))}")
        P("")
    if recycled:
        P("**d. Recycled this week**")
        P("")
        for c in recycled:
            P(f"- {md_link(c.get('name') or c.get('id'), clink(str(c.get('id'))))}")
        P("")
    if deals_att:
        P("**e. Deals needing attention**")
        P("")
        for d in deals_att:
            usd = money(d["_usd"]) if d["_usd"] is not None else "⚠️ none"
            P(f"- {md_link(d.get('dealname') or d.get('id'), dlink(str(d.get('id'))))} — "
              f"{d['_stage_label']}, {usd}")
        P("")
    if fixes or fixes_3d:
        P("**f. Data fixes**")
        P("")
        for c in fixes:
            P(f"- {md_link(c.get('name') or c.get('id'), clink(str(c.get('id'))))}")
        for r in fixes_3d:
            P(f"- {md_link(r['name'] or r['id'], clink(r['id']))} — status {r['status']} → {r['expected']}")
        P("")

    if is_nicola:
        if R["s3a"]:
            P("**3A — Companies to complete**")
            P("")
            for r in R["s3a"]:
                P(f"- {md_link(r['name'], colink(r['id']))} (owner: {r['owner']})")
            P("")
        if R["s3h"]:
            P("**3H — Won but not Customer**")
            P("")
            for c in R["s3h"]:
                P(f"- {md_link(c.get('name') or c.get('id'), colink(str(c.get('id'))))}")
            P("")

    return "\n".join(parts)


def bucket_owner_name(ctx, name):
    """Bucket by an already-resolved owner NAME."""
    return name if name in SALES_OWNERS else NICOLA_NAME


# =========================================================================
# Snapshot
# =========================================================================

def build_snapshot(ctx, R):
    contact_state = {
        str(c.get("id")): {"lc": c["_lc"], "status": c.get("hs_lead_status")}
        for c in ctx.contacts
    }
    deal_stage_by_id = {str(d.get("id")): str(d.get("dealstage")) for d in ctx.deals}
    worklist_ids = {
        "s3a": [r["id"] for r in R["s3a"]],
        "s3b_usd": [str(d.get("id")) for d in R["s3b_usd"]],
        "s3b_idle": [str(d.get("id")) for d in R["s3b_idle"]],
        "s3b_pastclose": [str(d.get("id")) for d in R["s3b_pastclose"]],
        "s3b_noowner": [str(d.get("id")) for d in R["s3b_noowner"]],
        "s3c": [str(c.get("id")) for c in R["s3c"]],
        "s3d": [r["id"] for r in R["s3d"]],
        "s3e": [str(c.get("id")) for c in R["s3e"]],
        "s3f": [str(c.get("id")) for c in R["s3f"]],
        "s3g": [str(i["c"].get("id")) for i in R["s3g"]],
        "s3h": [str(c.get("id")) for c in R["s3h"]],
        "s4a": [str(c.get("id")) for c in R["s4a"]],
        "s4c": [str(c.get("id")) for c in R["s4c"]],
        "s4d_stuck": [str(c.get("id")) for c in R["s4d_stuck"]],
    }
    meta = {
        "headline": R["headline"],
        "scorecard": {r["metric"]: r["actual"] for r in R["scorecard"]["rows"]},
        "section6": {w["name"]: w["healthy"] for w in R["workflows"]},
        "counts": {
            "contacts_b2b": len(ctx.contacts), "companies_b2b": len(ctx.companies),
            "deals_b2b": len(ctx.deals), "open_deals": len(R["open_deals"]),
            "open_usd": round(R["open_usd"], 2), "sql_total": R["sql_total"],
        },
    }
    return {
        "run_date": ctx.run_date.isoformat(),
        "generated_at": ctx.raw.get("generated_at"),
        "meta": meta,
        "contact_state": contact_state,
        "deal_stage_by_id": deal_stage_by_id,
        "worklist_ids": worklist_ids,
        "raw": ctx.raw,
    }


def load_prev_snapshot(snap_dir, run_date):
    if not os.path.isdir(snap_dir):
        return None
    cands = []
    for name in os.listdir(snap_dir):
        if not name.endswith(".json"):
            continue
        try:
            d = dt.date.fromisoformat(name[:-5])
        except ValueError:
            continue
        if d < run_date:
            cands.append((d, name))
    if not cands:
        return None
    cands.sort()
    with open(os.path.join(snap_dir, cands[-1][1])) as f:
        return json.load(f)


# =========================================================================
# Main
# =========================================================================

def main():
    ap = argparse.ArgumentParser(description="Brahmarsive weekly pipeline routine (Oct 2026)")
    ap.add_argument("--input", required=True, help="Pre-pulled raw_input.json (MCP-sourced)")
    ap.add_argument("--date", help="Run date YYYY-MM-DD (default: today UTC)")
    ap.add_argument("--outdir", default=".", help="Repo root for snapshots/ & reports/")
    args = ap.parse_args()

    with open(args.input) as f:
        raw = json.load(f)

    # Validate new-format schema early with a clear message.
    required = ["contacts_b2b", "companies_b2b", "deals_b2b", "owners", "lead_status_map"]
    missing = [k for k in required if k not in raw]
    if missing:
        sys.exit(
            "ERROR: raw_input.json is not in the Oct-2026 schema (missing: "
            + ", ".join(missing) + "). Re-pull via the HubSpot MCP tools per the spec."
        )

    run_date = (dt.date.fromisoformat(args.date) if args.date
                else dt.datetime.now(dt.timezone.utc).date())

    ctx = Ctx(raw, run_date)

    problems = run_guards(ctx)
    if problems:
        for p in problems:
            print("!! " + p, file=sys.stderr)
        sys.exit("Aborting: data guard(s) tripped (see above).")

    snap_dir = os.path.join(args.outdir, "snapshots")
    rep_dir = os.path.join(args.outdir, "reports")
    os.makedirs(snap_dir, exist_ok=True)
    os.makedirs(rep_dir, exist_ok=True)

    prev = load_prev_snapshot(snap_dir, run_date)

    R = compute(ctx, prev)
    report = render_report(ctx, R, prev)
    snapshot = build_snapshot(ctx, R)

    date = run_date.isoformat()
    snap_path = os.path.join(snap_dir, f"{date}.json")
    with open(snap_path, "w") as f:
        json.dump(snapshot, f, indent=2, default=str)
    rep_path = os.path.join(rep_dir, f"{date}.md")
    with open(rep_path, "w") as f:
        f.write(report)

    # Per-owner files
    owner_files = []
    for owner in SALES_OWNERS + [NICOLA_NAME]:
        block = render_owner_block(ctx, R, owner)
        if not block:
            continue
        fn = os.path.join(rep_dir, f"{date}_owner_{first_name(owner)}.md")
        with open(fn, "w") as f:
            f.write(f"# {owner} — Pipeline Actions ({date})\n\n" + block + "\n")
        owner_files.append(fn)

    print(f"Wrote {snap_path}")
    print(f"Wrote {rep_path}")
    for fn in owner_files:
        print(f"Wrote {fn}")
    if prev:
        print(f"Compared against previous snapshot: {prev['run_date']}")
    else:
        print("No previous snapshot found (comparison starts next run).")

    # ONE-OFF reminder after claim deadline if backlog remains.
    if run_date > dt.date.fromisoformat(CLAIM_DEADLINE) and len(R["s4a"]) > 0:
        print(f"NOTE: claim window closed; {len(R['s4a'])} contacts remain in the 4A backlog "
              "(see Nicola's block).")


if __name__ == "__main__":
    main()
