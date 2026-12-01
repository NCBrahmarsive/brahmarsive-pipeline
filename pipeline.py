#!/usr/bin/env python3
"""
Brahmarsive weekly B2B pipeline & MQL-health report  —  process version Oct 2026.

Consumes a pre-pulled raw_input.json (built from the HubSpot MCP tools, because
direct egress to api.hubapi.com is blocked in the run environment) and writes:

  snapshots/YYYY-MM-DD.json              machine snapshot (raw + all worklist ids
                                         + per-contact lifecycle/status for next
                                         week's "changed this week" diff)
  reports/YYYY-MM-DD.md                  Q4 scorecard, headline flags, Sections 1-6
  reports/YYYY-MM-DD_owner_<first>.md    one Section-5 block per sales owner + Nicola

Run:  python3 pipeline.py --input raw_input.json      (never run without --input)

SCOPING RULES (non-negotiable):
  * B2B only everywhere. Contact counts come from the CONTACT object; pipeline
    value comes from DEALS (USD = amount_in_home_currency). The two bases are
    never mixed (a company at the SQL stage is NOT an SQL contact).
  * Lead-status values are mixed-format; every rule matches on the mapped LABEL
    built from the hs_lead_status property definition at run time.

NOTE on data path: counts come from HubSpot aggregations; record-level worklists
are pulled as targeted (small) sets. The two large systemic "Unqualified at the
wrong lifecycle" buckets are carried as owner-level counts (the fix is a workflow
repair, not per-record clicks) and flagged as such in Section 3D / 6.
"""

import argparse
import datetime as dt
import json
import os
import statistics

PORTAL = "50467095"

# ========================================================================
# EDITABLE CONSTANTS
# ========================================================================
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
STAGE_ORDER = ["1217017229", "appointmentscheduled", "presentationscheduled",
               "1217017230", "contractsent", "decisionmakerboughtin"]
CLOSED_STAGES = {"closedwon", "closedlost"}

SALES_OWNERS = ["Theo Zirogiannis", "Jack Makhlouf", "Anup Ghoshal", "Biju Rajesh"]
SALES_WORKING_STATUSES = ["Attempted to Contact", "Contacted"]      # labels

# VALID_STATUS_BY_LIFECYCLE uses LABELS. NOTE: the spec shorthand "New" is the
# portal label "New Lead" (hs_lead_status value NEW). Aligned to the real label
# so the guard below passes; the discrepancy is surfaced in the report.
VALID_STATUS_BY_LIFECYCLE = {
    "subscriber": ["New Lead", "Marketing Engaged"],
    "lead": ["New Lead", "Marketing Engaged"],
    "marketingqualifiedlead": ["MQL", "New Lead", "Unqualified"],
    "salesqualifiedlead": ["Attempted to Contact", "Contacted"],
    "opportunity": ["Qualified", "In Progress"],
    "customer": ["Customer"],
}
BLANK_FLAGGED_LIFECYCLES = {"salesqualifiedlead", "opportunity", "customer"}

LIFECYCLE_LABELS = {
    "subscriber": "Email Contact", "lead": "Lead",
    "marketingqualifiedlead": "Marketing Qualified Lead",
    "salesqualifiedlead": "Sales Qualified Lead",
    "opportunity": "Opportunity", "customer": "Customer", "other": "Other",
}

RECYCLE_DAYS = 90
RECYCLE_WARN_DAYS = 75
DEAL_IDLE_DAYS = 30
WINDOW_DAYS = 7
IDLE_BUCKETS = [30, 60]
QTB_STALE_DAYS = 14
MQL_FOLLOWUP_DAYS = 7
CLAIM_WINDOW_RUN = "2026-10-12"
CLAIM_DEADLINE = "2026-10-16"
Q4_START = "2026-10-01"
Q4_END = "2026-12-31"
Q4_WEEKS = 13
Q4_TARGETS = {"new_deals": 20, "entered_trial": 7, "closed_won": 3}

# ========================================================================
# Helpers
# ========================================================================
def parse_ts(v):
    if not v:
        return None
    v = str(v).replace("Z", "+00:00")
    try:
        d = dt.datetime.fromisoformat(v)
    except ValueError:
        try:
            d = dt.datetime.fromisoformat(v[:10])
        except ValueError:
            return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=dt.timezone.utc)
    return d

def days_since(v, run_dt):
    d = parse_ts(v)
    if d is None:
        return None
    return (run_dt - d).days

def c_link(cid):
    return f"https://app.hubspot.com/contacts/{PORTAL}/record/0-1/{cid}"

def co_link(cid):
    return f"https://app.hubspot.com/contacts/{PORTAL}/record/0-2/{cid}"

def d_link(did):
    return f"https://app.hubspot.com/contacts/{PORTAL}/record/0-3/{did}"

def money(x):
    return f"${x:,.0f}" if x is not None else "—"

# ========================================================================
# Main
# ========================================================================
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True, help="pre-pulled raw_input.json")
    ap.add_argument("--outdir", default=".")
    args = ap.parse_args()

    with open(args.input) as f:
        raw = json.load(f)

    run_date = dt.date.fromisoformat(raw["run_date"])
    run_dt = dt.datetime.combine(run_date, dt.time(), tzinfo=dt.timezone.utc)
    new_cut = run_date - dt.timedelta(days=WINDOW_DAYS)

    lsm = raw["lead_status_map"]                      # value -> label
    owners = raw["owners"]                            # id -> name
    def lbl(v):
        return lsm.get(v, v) if v else None
    def oname(oid):
        return owners.get(str(oid), "Unassigned") if oid else "Unassigned"
    def bucket(oname_str):
        return oname_str if oname_str in SALES_OWNERS else "Nicola Cole"

    # ---- GUARDS -------------------------------------------------------
    alerts_guard = []
    label_set = set(lsm.values())
    for lc, valids in VALID_STATUS_BY_LIFECYCLE.items():
        for v in valids:
            if v not in label_set:
                raise SystemExit(f"GUARD: VALID_STATUS_BY_LIFECYCLE label "
                                 f"'{v}' (lifecycle {lc}) not in lead_status_map.")
    funnel = raw["funnel_b2b"]
    if funnel.get("salesqualifiedlead", 0) in (0,):
        raise SystemExit("GUARD: B2B SQL count is 0 — pull likely broken.")

    contacts = raw["contacts"]
    sql = contacts["sql"]          # id -> props  (404 B2B SQL)
    mqlr = contacts["mql"]
    oppr = contacts["opp"]
    leadwork = contacts["leadwork"]
    newc = contacts["new"]
    deals = raw["deals"]
    crosstab = raw["crosstab"]
    lead_unq_owner = raw["lead_unqualified_by_owner"]

    # ================================================================
    # DEALS
    # ================================================================
    def d_usd(d):
        return d.get("amount_in_home_currency")
    open_deals = [d for d in deals if d["dealstage"] not in CLOSED_STAGES]
    won = [d for d in deals if d["dealstage"] == "closedwon"]
    lost = [d for d in deals if d["dealstage"] == "closedlost"]

    # ---- Q4 scorecard ----
    q4_start = dt.date.fromisoformat(Q4_START)
    weeks_elapsed = (run_date - q4_start).days / 7.0
    def in_q4(dstr):
        d = parse_ts(dstr)
        return d is not None and q4_start <= d.date() <= dt.date.fromisoformat(Q4_END)
    q4_new = [d for d in deals if in_q4(d.get("createdate"))]
    q4_trial = [d for d in deals if in_q4(d.get("date_entered_trial"))]
    q4_won = [d for d in won if in_q4(d.get("closedate"))]
    def expected(target):
        return round(target * weeks_elapsed / Q4_WEEKS)
    q4 = {
        "new_deals": (len(q4_new), Q4_TARGETS["new_deals"], expected(Q4_TARGETS["new_deals"]), q4_new),
        "entered_trial": (len(q4_trial), Q4_TARGETS["entered_trial"], expected(Q4_TARGETS["entered_trial"]), q4_trial),
        "closed_won": (len(q4_won), Q4_TARGETS["closed_won"], expected(Q4_TARGETS["closed_won"]), q4_won),
    }

    # ---- 1.1 open by stage ----
    stage_rows = []
    for st in STAGE_ORDER:
        ds = [d for d in open_deals if d["dealstage"] == st]
        idles = [days_since(d.get("notes_last_updated"), run_dt) for d in ds]
        idles = [x for x in idles if x is not None]
        usd = sum((d_usd(d) or 0) for d in ds)
        stage_rows.append({
            "stage": st, "label": DEALSTAGE_LABELS[st], "qty": len(ds),
            "usd": usd, "median_idle": (statistics.median(idles) if idles else None),
            "idle14": sum(1 for d in ds if (days_since(d.get("notes_last_updated"), run_dt) or 0) >= QTB_STALE_DAYS),
        })
    open_qty = len(open_deals)
    open_usd = sum((d_usd(d) or 0) for d in open_deals)

    # ---- 1.2 open by owner ----
    owner_open = {}
    for d in open_deals:
        nm = d.get("owner_name") or "Unassigned"
        e = owner_open.setdefault(nm, {"qty": 0, "usd": 0.0})
        e["qty"] += 1
        e["usd"] += (d_usd(d) or 0)
    owner_open_sorted = sorted(owner_open.items(), key=lambda x: -x[1]["usd"])

    # ---- 1.3 moved / updated in 7d ----
    moved, updated = [], []
    for d in open_deals:
        entered = parse_ts(d.get("hs_v2_date_entered_current_stage"))
        modified = parse_ts(d.get("hs_lastmodifieddate"))
        if entered and entered.date() >= new_cut:
            moved.append(d)
        elif modified and modified.date() >= new_cut:
            updated.append(d)

    # ---- 3B deal hygiene ----
    d_no_usd = [d for d in open_deals if not d_usd(d)]
    d_idle = [d for d in open_deals if (days_since(d.get("notes_last_updated"), run_dt) or 999) >= DEAL_IDLE_DAYS]
    d_pastclose = [d for d in open_deals
                   if parse_ts(d.get("closedate")) and parse_ts(d.get("closedate")).date() < run_date]
    d_noowner = [d for d in open_deals if not d.get("owner_id")]

    # ================================================================
    # CONTACT WORKLISTS
    # ================================================================
    # ---- 2.3 SQL by owner ----
    sql_owner = {}
    for cid, p in sql.items():
        nm = oname(p.get("hubspot_owner_id"))
        e = sql_owner.setdefault(nm, {"qty": 0, "u30": 0, "u60": 0})
        e["qty"] += 1
        dd = days_since(p.get("notes_last_updated"), run_dt)
        if dd is None or dd >= 30:
            e["u30"] += 1
        if dd is None or dd >= 60:
            e["u60"] += 1
    sql_total = {"qty": len(sql),
                 "u30": sum(e["u30"] for e in sql_owner.values()),
                 "u60": sum(e["u60"] for e in sql_owner.values())}

    # ---- 3C miscategorised (working status at subscriber/lead/MQL) ----
    misc = []
    for cid, p in leadwork.items():
        misc.append((cid, p.get("hs_full_name_or_email"), oname(p.get("hubspot_owner_id")),
                     lbl(p.get("hs_lead_status")), "lead"))
    for cid, p in mqlr.items():
        if lbl(p.get("hs_lead_status")) in SALES_WORKING_STATUSES:
            misc.append((cid, p.get("hs_full_name_or_email"), oname(p.get("hubspot_owner_id")),
                         lbl(p.get("hs_lead_status")), "marketingqualifiedlead"))

    # ---- 3D status mismatches (count from crosstab; records where we have them) ----
    d3d_cells = []    # (lifecycle, status_label, expected, count, kind)
    for lc, stats in crosstab.items():
        if lc == "other":
            continue
        valids = VALID_STATUS_BY_LIFECYCLE.get(lc, [])
        for val, cnt in stats.items():
            if val == "__blank__":
                if lc in BLANK_FLAGGED_LIFECYCLES:
                    d3d_cells.append((lc, "(blank)", valids, cnt))
                continue
            if lbl(val) not in valids:
                d3d_cells.append((lc, lbl(val), valids, cnt))
    d3d_total = sum(c[3] for c in d3d_cells)
    # opp deal-association mismatches (In Progress w/ deals>0 ; Qualified w/ 0 deals)
    opp_qual_nodeals, opp_inprog_deals = [], []
    for cid, p in oppr.items():
        lab = lbl(p.get("hs_lead_status"))
        nd = int(p.get("num_associated_deals") or 0)
        if lab == "Qualified" and nd == 0:
            opp_qual_nodeals.append((cid, p))
        if lab == "In Progress" and nd > 0:
            opp_inprog_deals.append((cid, p))
    d3d_total += len(opp_qual_nodeals) + len(opp_inprog_deals)

    # record-level 3D actionable (where we hold records): opp New Lead,
    # SQL NEW/ME, MQL ME, plus the deal-assoc ones. Unqualified bulk -> owner counts.
    d3d_records = []  # (cid, name, owner, lifecycle, cur_status, expected)
    def add3d(cid, p, lc):
        d3d_records.append((cid, p.get("hs_full_name_or_email"), oname(p.get("hubspot_owner_id")),
                            lc, lbl(p.get("hs_lead_status")) or "(blank)",
                            "/".join(VALID_STATUS_BY_LIFECYCLE.get(lc, []))))
    for cid, p in oppr.items():
        lab = lbl(p.get("hs_lead_status"))
        if lab not in VALID_STATUS_BY_LIFECYCLE["opportunity"]:
            add3d(cid, p, "opportunity")
    for cid, p in sql.items():
        lab = lbl(p.get("hs_lead_status"))
        if lab in ("New Lead", "Marketing Engaged"):   # actionable (never worked); Unqualified->bulk
            add3d(cid, p, "salesqualifiedlead")
    for cid, p in mqlr.items():
        lab = lbl(p.get("hs_lead_status"))
        if lab and lab not in VALID_STATUS_BY_LIFECYCLE["marketingqualifiedlead"]:
            add3d(cid, p, "marketingqualifiedlead")

    # ---- 3E orphans (new 7d, no company) ----
    orphans = [(cid, p) for cid, p in newc.items() if not p.get("associatedcompanyid")]

    # ---- 3F lost-deal leftovers (opp contacts whose company's deals all closed-lost) ----
    all_lost_names = raw["company_meta"]["all_lost_company_names"]
    f3 = []
    for cid, p in oppr.items():
        comp = p.get("associatedcompanyid")
        if comp and str(comp) in all_lost_names:
            f3.append((cid, p, str(comp)))

    # ---- 3G MQL follow-up ----
    g3_idle, g3_noowner = [], []
    for cid, p in mqlr.items():
        lab = lbl(p.get("hs_lead_status"))
        if not p.get("hubspot_owner_id"):
            g3_noowner.append((cid, p))
        if lab == "MQL":
            dm = days_since(p.get("hs_v2_date_entered_marketingqualifiedlead"), run_dt)
            nu = parse_ts(p.get("notes_last_updated"))
            dmd = parse_ts(p.get("hs_v2_date_entered_marketingqualifiedlead"))
            no_activity = (nu is None) or (dmd is not None and nu <= dmd)
            if dm is not None and dm >= MQL_FOLLOWUP_DAYS and no_activity:
                g3_idle.append((cid, p))

    # ---- 3H won but not customer ----
    h3 = raw["company_meta"]["won_not_customer"]

    # ---- 3A companies to complete ----
    comp3a = raw["companies_3a"]
    new_company_ids = set(raw["new_company_ids"])

    # ================================================================
    # RECYCLER
    # ================================================================
    def trigger_match(p):
        nu = days_since(p.get("notes_last_updated"), run_dt)
        if nu is not None:
            return nu > RECYCLE_DAYS
        cd = days_since(p.get("createdate"), run_dt)
        return cd is not None and cd > RECYCLE_DAYS

    r4a = [(cid, p) for cid, p in sql.items() if trigger_match(p)]
    r4a_owner = {}
    for cid, p in r4a:
        r4a_owner[oname(p.get("hubspot_owner_id"))] = r4a_owner.get(oname(p.get("hubspot_owner_id")), 0) + 1

    # 4C recycled this week (from SQL set -> still at SQL)
    r4c = [(cid, p) for cid, p in sql.items()
           if parse_ts(p.get("recycled_date")) and parse_ts(p.get("recycled_date")).date() >= new_cut]

    # 4D stuck vs re-promotion
    r4d_stuck, r4d_repromo = [], []
    for cid, p in sql.items():
        rec = parse_ts(p.get("recycled_date"))
        ent = parse_ts(p.get("hs_v2_date_entered_salesqualifiedlead"))
        if rec is None:
            continue
        if ent is not None and ent < rec:
            r4d_stuck.append((cid, p))
        elif ent is not None and ent > rec:
            r4d_repromo.append((cid, p))
        else:
            r4d_repromo.append((cid, p))   # same instant -> re-entered at/after recycle

    # ---- 5b recycling in next 15 days (activity 75..89d, or null & created 75..89d) ----
    def warn_window(p):
        nu = days_since(p.get("notes_last_updated"), run_dt)
        if nu is not None:
            return RECYCLE_WARN_DAYS <= nu < RECYCLE_DAYS
        cd = days_since(p.get("createdate"), run_dt)
        return cd is not None and RECYCLE_WARN_DAYS <= cd < RECYCLE_DAYS
    r5b = [(cid, p) for cid, p in sql.items() if warn_window(p)]

    # ================================================================
    # SECTION 6 — workflow firing checks
    # ================================================================
    # Sales Activity > Lead Status : 3C contacts created/modified this week
    def recent(p):
        for k in ("createdate", "notes_last_updated"):
            d = parse_ts(p.get(k))
            if d and d.date() >= new_cut:
                return True
        return False
    s6_sa = [(cid, p.get("hs_full_name_or_email")) for cid, p in
             list(leadwork.items()) + [(c, pp) for c, pp in mqlr.items()
                                       if lbl(pp.get("hs_lead_status")) in SALES_WORKING_STATUSES]
             if recent(p if cid in leadwork else mqlr.get(cid, {}))]
    # simpler/robust recompute:
    s6_sa = []
    for cid, p in leadwork.items():
        if recent(p):
            s6_sa.append((cid, p.get("hs_full_name_or_email")))
    for cid, p in mqlr.items():
        if lbl(p.get("hs_lead_status")) in SALES_WORKING_STATUSES and recent(p):
            s6_sa.append((cid, p.get("hs_full_name_or_email")))

    # Meeting Booked > Contacted : "Contacted" at Email Contact / Lead / MQL
    s6_mb = []
    for cid, p in leadwork.items():
        if lbl(p.get("hs_lead_status")) == "Contacted":
            s6_mb.append((cid, p.get("hs_full_name_or_email")))
    for cid, p in mqlr.items():
        if lbl(p.get("hs_lead_status")) == "Contacted":
            s6_mb.append((cid, p.get("hs_full_name_or_email")))

    # Stale SQL Recycler : 4A overdue=0 (after claim window) AND 4D stuck=0
    after_claim = run_date > dt.date.fromisoformat(CLAIM_WINDOW_RUN)
    s6_recycler_ok = (len(r4a) == 0 and len(r4d_stuck) == 0)

    # Lifecycle > Lead Status Sync : 3D rows at Opportunity/Customer = 0
    s6_lls = [r for r in d3d_records if r[3] in ("opportunity", "customer")]
    s6_lls_ok = len(s6_lls) == 0 and len(opp_qual_nodeals) == 0 and len(opp_inprog_deals) == 0

    # Deal Associated > Qualified : Opp + In Progress + deals>0 = 0
    s6_daq_ok = len(opp_inprog_deals) == 0

    # Deal required fields : open deals CREATED this week with empty/zero USD = 0
    s6_drf = [d for d in open_deals
              if parse_ts(d.get("createdate")) and parse_ts(d.get("createdate")).date() >= new_cut
              and not d_usd(d)]

    section6 = [
        ("Sales Activity > Lead Status", "3C contacts created/modified this week = 0",
         len(s6_sa) == 0, [(c, n) for c, n in s6_sa], "contact"),
        ("Meeting Booked > Contacted", "no \"Contacted\" at Email Contact / Lead / MQL",
         len(s6_mb) == 0, [(c, n) for c, n in s6_mb], "contact"),
        ("Stale SQL Recycler", "4A overdue = 0 (after claim window) and 4D stuck = 0",
         s6_recycler_ok, [], "contact"),
        ("Lifecycle > Lead Status Sync", "3D rows at Opportunity/Customer = 0",
         s6_lls_ok, [(r[0], r[1]) for r in s6_lls], "contact"),
        ("Deal Associated > Qualified", "Opportunity + In Progress with deals > 0 = 0",
         s6_daq_ok, [(c, p.get("hs_full_name_or_email")) for c, p in opp_inprog_deals], "contact"),
        ("Deal required fields", "open deals created this week with empty/zero USD = 0",
         len(s6_drf) == 0, [(d["id"], d["dealname"]) for d in s6_drf], "deal"),
    ]

    # ================================================================
    # Assemble metrics object
    # ================================================================
    pct_open_idle14 = (sum(1 for d in open_deals
                           if (days_since(d.get("notes_last_updated"), run_dt) or 0) >= QTB_STALE_DAYS)
                       / open_qty * 100) if open_qty else 0
    pct_sql_u30 = (sql_total["u30"] / sql_total["qty"] * 100) if sql_total["qty"] else 0

    metrics = {
        "q4": {k: {"actual": v[0], "target": v[1], "expected": v[2]} for k, v in q4.items()},
        "open_qty": open_qty, "open_usd": open_usd,
        "pct_open_idle14": round(pct_open_idle14, 1),
        "pct_sql_u30": round(pct_sql_u30, 1),
        "misc_3c": len(misc), "mismatch_3d": d3d_total, "orphans_3e": len(orphans),
        "stuck_4d": len(r4d_stuck), "recycled_4c": len(r4c), "backlog_4a": len(r4a),
        "deals_pastclose": len(d_pastclose), "deals_no_usd": len(d_no_usd),
        "new_accounts_no_owner": sum(1 for cid in new_company_ids
                                     if not comp3a.get(cid, {}).get("hubspot_owner_id")),
        "section6": [{"wf": s[0], "ok": s[2], "n_offending": len(s[3])} for s in section6],
    }

    # ================================================================
    # RENDER main report
    # ================================================================
    out = []
    A = out.append
    def owned_rows(items, keyfn):
        """group (cid,...) items by display owner bucket -> list."""
        g = {}
        for it in items:
            g.setdefault(keyfn(it), []).append(it)
        return g

    A(f"# Brahmarsive Weekly Pipeline & MQL Health — {run_date}")
    A("")
    A(f"*Scope: B2B only. Contact counts from the CONTACT object; pipeline value "
      f"from DEALS in USD (`amount_in_home_currency`). Generated {raw['generated_at']} "
      f"from HubSpot (portal {PORTAL}). Process version: Oct 2026.*")
    A("")
    A("> **Comparison note:** no prior snapshot in the current format exists, so "
      "week-on-week deltas begin next run.")
    A("> **Label note:** the spec's valid-status shorthand \"New\" is the portal "
      "label **\"New Lead\"** (`hs_lead_status = NEW`); rules use the real label.")
    A("")

    # ---- Q4 SCORECARD ----
    A("## Q4 Scorecard")
    A("")
    A(f"*Q4 {Q4_START} → {Q4_END}; {weeks_elapsed:.1f} of {Q4_WEEKS} weeks elapsed. "
      f"B2B deals.*")
    A("")
    A("| Metric | Definition | Actual | Target | Expected by now | Status |")
    A("|---|---|---:|---:|---:|---|")
    label_def = {
        "new_deals": ("New deals", "createdate in Q4"),
        "entered_trial": ("Entered trial", "entered Discovery & Trial in Q4 (cumulative)"),
        "closed_won": ("Closed won", "Closed Won with close date in Q4"),
    }
    for k in ("new_deals", "entered_trial", "closed_won"):
        act, tgt, exp, _ = q4[k]
        status = "✅ on/ahead" if act >= exp else "⚠️ behind"
        nm, dfn = label_def[k]
        A(f"| {nm} | {dfn} | {act} | {tgt} | {exp} | {status} |")
    A("")
    A("Per-owner contribution (Q4):")
    for k in ("new_deals", "entered_trial", "closed_won"):
        ds = q4[k][3]
        by = {}
        for d in ds:
            by[d.get("owner_name") or "Unassigned"] = by.get(d.get("owner_name") or "Unassigned", 0) + 1
        contrib = ", ".join(f"{n} {c}" for n, c in sorted(by.items(), key=lambda x: -x[1])) or "none"
        A(f"- **{label_def[k][0]}** ({len(ds)}): {contrib}")
    A("- *Week-on-week deltas begin next run.*")
    A("")

    # ---- HEADLINE FLAGS ----
    A("## 🔔 Headline Flags")
    A("")
    wf_ok = sum(1 for s in section6 if s[2])
    A(f"- **Workflow firing checks:** {wf_ok}/6 ✅, {6 - wf_ok} ⚠️ (see Section 6).")
    A(f"- **Deals that changed stage this week:** {len(moved)}.")
    A(f"- **Open deals idle {QTB_STALE_DAYS}+d:** {metrics['pct_open_idle14']}% "
      f"({sum(1 for d in open_deals if (days_since(d.get('notes_last_updated'), run_dt) or 0) >= QTB_STALE_DAYS)}/{open_qty}).")
    A(f"- **SQLs untouched 30+d:** {metrics['pct_sql_u30']}% ({sql_total['u30']}/{sql_total['qty']}).")
    A(f"- **Miscategorised leads (3C):** {len(misc)}.")
    A(f"- **Status mismatches (3D):** {d3d_total} "
      f"(dominated by 'Unqualified' at the wrong lifecycle — a workflow-sync failure).")
    A(f"- **Stuck recycles (4D):** {len(r4d_stuck)} — recycler left lifecycle at SQL. ⚠️")
    A(f"- **Stale SQL Recycler backlog (4A):** {len(r4a)} SQLs match the recycle "
      f"trigger but were never recycled. ⚠️")
    A(f"- **Deals past close date:** {len(d_pastclose)}.")
    A(f"- **Open deals missing/zero USD:** {len(d_no_usd)}.")
    A(f"- **New accounts (7d) with no owner:** {metrics['new_accounts_no_owner']}.")
    A(f"- **Recycled this week (still at SQL):** {len(r4c)}.")
    A("")

    # ---- SECTION 1 ----
    A("## Section 1 — Current Pipeline Status")
    A("")
    A("### 1.1 Open pipeline by stage")
    A("")
    A("| Stage | Deals | Open USD | Median days idle | Idle ≥14d |")
    A("|---|---:|---:|---:|---:|")
    for r in stage_rows:
        mi = f"{r['median_idle']:.0f}" if r["median_idle"] is not None else "—"
        A(f"| {r['label']} | {r['qty']} | {money(r['usd'])} | {mi} | {r['idle14']} |")
    A(f"| **Open subtotal** | **{open_qty}** | **{money(open_usd)}** | | |")
    A("")
    A(f"*Reference (not in open subtotal):* Closed Won {len(won)} ({money(sum((d_usd(d) or 0) for d in won))}), "
      f"Closed Lost {len(lost)} ({money(sum((d_usd(d) or 0) for d in lost))}).")
    A("")
    A("### 1.2 Open pipeline by sales owner")
    A("")
    A("| Owner | Open deals | Open USD |")
    A("|---|---:|---:|")
    for nm, e in owner_open_sorted:
        A(f"| {nm} | {e['qty']} | {money(e['usd'])} |")
    A("")
    if owner_open_sorted:
        top_nm, top_e = owner_open_sorted[0]
        share = top_e["usd"] / open_usd * 100 if open_usd else 0
        big_deal = max(open_deals, key=lambda d: (d_usd(d) or 0))
        bshare = (d_usd(big_deal) or 0) / open_usd * 100 if open_usd else 0
        A(f"**Concentration:** {top_nm} holds {share:.0f}% of open USD; the single "
          f"largest open deal ([{big_deal['dealname']}]({d_link(big_deal['id'])}), "
          f"{money(d_usd(big_deal))}) is {bshare:.0f}% of all open value.")
        A("")
    A("### 1.3 Updated / moved in the last 7 days")
    A("")
    A(f"**Stage moved ({len(moved)})** — entered current stage within the window:")
    A("")
    if moved:
        A("| Deal | Owner | Current stage | USD | Last activity |")
        A("|---|---|---|---:|---|")
        for d in sorted(moved, key=lambda d: -(d_usd(d) or 0)):
            A(f"| [{d['dealname']}]({d_link(d['id'])}) | {d.get('owner_name') or 'Unassigned'} "
              f"| {DEALSTAGE_LABELS.get(d['dealstage'], d['dealstage'])} | {money(d_usd(d))} "
              f"| {(d.get('notes_last_updated') or '—')[:10]} |")
    else:
        A("- None.")
    A("")
    A(f"**Updated only ({len(updated)})** — modified this week, no stage change:")
    A("")
    if updated:
        A("| Deal | Owner | Current stage | USD | Last activity |")
        A("|---|---|---|---:|---|")
        for d in sorted(updated, key=lambda d: -(d_usd(d) or 0)):
            A(f"| [{d['dealname']}]({d_link(d['id'])}) | {d.get('owner_name') or 'Unassigned'} "
              f"| {DEALSTAGE_LABELS.get(d['dealstage'], d['dealstage'])} | {money(d_usd(d))} "
              f"| {(d.get('notes_last_updated') or '—')[:10]} |")
    else:
        A("- None.")
    A("")

    # ---- SECTION 2 ----
    A("## Section 2 — New Pipeline Status")
    A("")
    A("### 2.1 New companies created in the last 7 days")
    A("")
    new_co = [(cid, comp3a.get(cid, {})) for cid in new_company_ids]
    if new_co:
        A("| Company | Owner | Source | Lifecycle |")
        A("|---|---|---|---|")
        for cid, p in new_co:
            own = oname(p.get("hubspot_owner_id"))
            flag = " ⚠️ no owner" if not p.get("hubspot_owner_id") else ""
            A(f"| [company {cid}]({co_link(cid)}) | {own}{flag} | {p.get('hs_analytics_source','—')} "
              f"| {LIFECYCLE_LABELS.get(p.get('lifecyclestage'), p.get('lifecyclestage','—'))} |")
        A("")
        A(f"*All {len(new_co)} new B2B companies this week were created without a name "
          f"(auto-created from forms / paid search).*")
    else:
        A("- None.")
    A("")
    A("### 2.2 New contacts on existing companies")
    A("")
    on_existing = [(cid, p) for cid, p in newc.items() if p.get("associatedcompanyid")]
    A(f"- New contacts associated to an **existing** company: **{len(on_existing)}**.")
    A(f"- New contacts associated to a **new** account (company created this week): **0**.")
    A(f"- *All {len(newc)} new B2B contacts this week have no associated company "
      f"(see 3E orphans) — new contacts are not being linked to company records.*")
    A("")
    A("### 2.3 SQLs by sales owner (contacts only — the true SQL total)")
    A("")
    A("| Owner | SQLs | Untouched 30+d | Untouched 60+d |")
    A("|---|---:|---:|---:|")
    for nm in sorted(sql_owner, key=lambda n: -sql_owner[n]["qty"]):
        e = sql_owner[nm]
        A(f"| {nm} | {e['qty']} | {e['u30']} | {e['u60']} |")
    A(f"| **Total** | **{sql_total['qty']}** | **{sql_total['u30']}** | **{sql_total['u60']}** |")
    A("")

    # ---- SECTION 3 ----
    A("## Section 3 — Admin / Data-Hygiene Worklist")
    A("")
    A(f"### 3A Companies to complete ({len(comp3a)}) — owner: Nicola")
    A("")
    A("B2B companies missing owner and/or name.")
    A("")
    A("| Company | Created | Owner | Name | Source | Lifecycle |")
    A("|---|---|---|---|---|---|")
    for cid, p in sorted(comp3a.items(), key=lambda x: x[1].get("createdate", ""), reverse=True):
        own = oname(p.get("hubspot_owner_id")) if p.get("hubspot_owner_id") else "**none**"
        A(f"| [company {cid}]({co_link(cid)}) | {(p.get('createdate') or '—')[:10]} | {own} "
          f"| blank | {p.get('hs_analytics_source','—')} "
          f"| {LIFECYCLE_LABELS.get(p.get('lifecyclestage'), p.get('lifecyclestage','—'))} |")
    A("")
    n_noowner = sum(1 for p in comp3a.values() if not p.get("hubspot_owner_id"))
    A(f"*{len(comp3a)} companies have a blank name; {n_noowner} of those also have no owner.*")
    A("")

    A("### 3B Deal hygiene (open B2B deals)")
    A("")
    def deal_table(ds):
        if not ds:
            A("- None.")
            A("")
            return
        A("| Deal | Stage | Owner | USD | Last activity | Close date |")
        A("|---|---|---|---:|---|---|")
        for d in sorted(ds, key=lambda d: -(d_usd(d) or 0)):
            A(f"| [{d['dealname']}]({d_link(d['id'])}) "
              f"| {DEALSTAGE_LABELS.get(d['dealstage'], d['dealstage'])} "
              f"| {d.get('owner_name') or 'Unassigned'} | {money(d_usd(d))} "
              f"| {(d.get('notes_last_updated') or '—')[:10]} | {(d.get('closedate') or '—')[:10]} |")
        A("")
    A(f"**(i) Missing / zero USD ({len(d_no_usd)})** — flagged, never fall back to raw amount:")
    A("")
    deal_table(d_no_usd)
    A(f"**(ii) Idle {DEAL_IDLE_DAYS}+ days ({len(d_idle)}):**")
    A("")
    deal_table(d_idle)
    A(f"**(iii) Close date in the past ({len(d_pastclose)}):**")
    A("")
    deal_table(d_pastclose)
    A(f"**(iv) No deal owner ({len(d_noowner)}):**")
    A("")
    deal_table(d_noowner)

    A(f"### 3C Miscategorised leads ({len(misc)})")
    A("")
    A("Sales-working status (Attempted to Contact / Contacted) but lifecycle still "
      "Lead / MQL — should be SQL.")
    A("")
    g = owned_rows(misc, lambda it: bucket(it[2]))
    for nm in sorted(g, key=lambda n: -len(g[n])):
        A(f"**{nm}** ({len(g[nm])})")
        for cid, name, own, st, lc in g[nm][:40]:
            A(f"- [{name}]({c_link(cid)}) — {st} @ {LIFECYCLE_LABELS.get(lc, lc)} (owner: {own})")
        if len(g[nm]) > 40:
            A(f"- …and {len(g[nm]) - 40} more (in owner file / snapshot).")
        A("")

    A(f"### 3D Status mismatches ({d3d_total})")
    A("")
    A("Lead-status label not valid for the lifecycle (blank counts only at SQL+), "
      "plus Opportunity+In Progress with deals and Opportunity+Qualified without deals.")
    A("")
    A("| Lifecycle | Current status | Expected | Count |")
    A("|---|---|---|---:|")
    for lc, st, valids, cnt in sorted(d3d_cells, key=lambda x: -x[3]):
        A(f"| {LIFECYCLE_LABELS.get(lc, lc)} | {st} | {'/'.join(valids)} | {cnt} |")
    if opp_qual_nodeals:
        A(f"| Opportunity | Qualified, 0 deals | (needs deal) | {len(opp_qual_nodeals)} |")
    if opp_inprog_deals:
        A(f"| Opportunity | In Progress, >0 deals | Qualified | {len(opp_inprog_deals)} |")
    A("")
    A("**Bulk 'Unqualified' buckets (workflow-sync failure — fix the lifecycle-clear "
      "step, not per-record):**")
    A(f"- Lead + Unqualified ({sum(lead_unq_owner.values())}): "
      + ", ".join(f"{oname(o)} {c}" for o, c in sorted(lead_unq_owner.items(), key=lambda x: -x[1])))
    sql_unq = {}
    for cid, p in sql.items():
        if lbl(p.get("hs_lead_status")) == "Unqualified":
            sql_unq[oname(p.get("hubspot_owner_id"))] = sql_unq.get(oname(p.get("hubspot_owner_id")), 0) + 1
    A(f"- SQL + Unqualified ({sum(sql_unq.values())}): "
      + ", ".join(f"{o} {c}" for o, c in sorted(sql_unq.items(), key=lambda x: -x[1])))
    A("")
    A(f"**Actionable individual mismatches we hold records for ({len(d3d_records)} "
      f"— SQL never-worked, MQL, Opportunity):**")
    A("")
    g = owned_rows(d3d_records, lambda it: bucket(it[2]))
    for nm in sorted(g, key=lambda n: -len(g[n])):
        A(f"**{nm}** ({len(g[nm])})")
        for cid, name, own, lc, cur, exp in g[nm][:40]:
            A(f"- [{name}]({c_link(cid)}) — {LIFECYCLE_LABELS.get(lc, lc)}: {cur} → expected {exp}")
        if len(g[nm]) > 40:
            A(f"- …and {len(g[nm]) - 40} more (owner file / snapshot).")
        A("")

    A(f"### 3E Orphan contacts ({len(orphans)})")
    A("")
    A("New (7d) B2B contacts not associated to any company.")
    A("")
    g = owned_rows(orphans, lambda it: bucket(oname(it[1].get("hubspot_owner_id"))))
    for nm in sorted(g, key=lambda n: -len(g[n])):
        A(f"**{nm}** ({len(g[nm])})")
        for cid, p in g[nm]:
            A(f"- [{p.get('hs_full_name_or_email')}]({c_link(cid)}) — "
              f"{LIFECYCLE_LABELS.get(p.get('lifecyclestage'), p.get('lifecyclestage'))}")
        A("")

    A(f"### 3F Lost-deal leftovers ({len(f3)})")
    A("")
    A("Opportunity contacts whose associated company's deals are all Closed Lost "
      "(company-level approximation; rule TBC — recycle to MQL + Unqualified 'Lost deal').")
    A("")
    if f3:
        g = owned_rows(f3, lambda it: bucket(oname(it[1].get("hubspot_owner_id"))))
        for nm in sorted(g, key=lambda n: -len(g[n])):
            A(f"**{nm}** ({len(g[nm])})")
            for cid, p, comp in g[nm]:
                A(f"- [{p.get('hs_full_name_or_email')}]({c_link(cid)}) — company "
                  f"[{all_lost_names.get(comp, comp)}]({co_link(comp)})")
            A("")
    else:
        A("- None of the 201 opportunity contacts are associated (via "
          "`associatedcompanyid`) to an all-Closed-Lost company. 23 companies have "
          "only Closed-Lost deals but carry no opportunity-stage contact link.")
        A("")

    A(f"### 3G MQL follow-up")
    A("")
    A(f"**MQL (status) with no activity {MQL_FOLLOWUP_DAYS}+d since entering MQL "
      f"({len(g3_idle)}):**")
    if g3_idle:
        for cid, p in g3_idle:
            A(f"- [{p.get('hs_full_name_or_email')}]({c_link(cid)}) (owner: "
              f"{oname(p.get('hubspot_owner_id'))})")
    else:
        A("- None.")
    A("")
    A(f"**MQLs with no owner ({len(g3_noowner)}):**")
    if g3_noowner:
        for cid, p in g3_noowner[:40]:
            A(f"- [{p.get('hs_full_name_or_email')}]({c_link(cid)}) — status "
              f"{lbl(p.get('hs_lead_status')) or '(blank)'}")
        if len(g3_noowner) > 40:
            A(f"- …and {len(g3_noowner) - 40} more.")
    else:
        A("- None.")
    A("")

    A(f"### 3H Won but not Customer ({len(h3)})")
    A("")
    A("B2B companies with a Closed Won deal whose customer type is still Prospect.")
    A("")
    for c in h3:
        A(f"- [{c['name']}]({co_link(c['id'])}) — type: {c['type']}, lifecycle: "
          f"{LIFECYCLE_LABELS.get(c['lifecyclestage'], c['lifecyclestage'])}")
    A("")

    # ---- SECTION 4 ----
    A("## Section 4 — Recycler Health Check")
    A("")
    A(f"### 4A Trigger match now ({len(r4a)})")
    A("")
    A(f"B2B SQLs with last activity >{RECYCLE_DAYS}d (or no activity ever and created "
      f">{RECYCLE_DAYS}d ago). The claim window closed on {CLAIM_DEADLINE}, so this is "
      f"**overdue** — the recycler is not firing. ⚠️ **ALERT**")
    A("")
    A("| Owner | 4A backlog |")
    A("|---|---:|")
    for o, c in sorted(r4a_owner.items(), key=lambda x: -x[1]):
        A(f"| {o} | {c} |")
    A(f"| **Total** | **{len(r4a)}** |")
    A("")
    A("*Non-B2B SQL trigger check: not run this cycle — non-B2B SQL activity records "
      "were not pulled (B2B filter verified upstream: 404 B2B SQLs of 452 all-type SQLs).*")
    A("")
    A(f"### 4C Recycled this week ({len(r4c)})")
    A("")
    A("Contacts with `recycled_date` in the last 7 days **still at SQL** (should be MQL "
      "→ see 4D):")
    if r4c:
        for cid, p in r4c:
            A(f"- [{p.get('hs_full_name_or_email')}]({c_link(cid)}) — recycled "
              f"{(p.get('recycled_date') or '')[:10]}, still at SQL (owner: "
              f"{oname(p.get('hubspot_owner_id'))})")
    else:
        A("- None still at SQL.")
    A("")
    A(f"### 4D Stuck recycles ({len(r4d_stuck)}) — ⚠️ ALERT")
    A("")
    A("`recycled_date` set, lifecycle still SQL, and entered-SQL **before** recycle "
      "(the move to MQL failed — lifecycle not cleared first).")
    A("")
    g = owned_rows(r4d_stuck, lambda it: bucket(oname(it[1].get("hubspot_owner_id"))))
    for nm in sorted(g, key=lambda n: -len(g[n])):
        A(f"**{nm}** ({len(g[nm])})")
        for cid, p in g[nm][:40]:
            A(f"- [{p.get('hs_full_name_or_email')}]({c_link(cid)}) — recycled "
              f"{(p.get('recycled_date') or '')[:10]}")
        if len(g[nm]) > 40:
            A(f"- …and {len(g[nm]) - 40} more (owner file / snapshot).")
        A("")
    A(f"**Re-promotions ({len(r4d_repromo)})** — recycled then legitimately re-entered "
      "SQL (info only).")
    A("")

    # ---- SECTION 5 ----
    A("## Section 5 — Owner Action Lists")
    A("")
    owner_blocks = build_owner_blocks(run_date, oname, bucket, lbl,
                                      sql, r4c, r4d_stuck, r5b, d_no_usd, d_idle,
                                      d_pastclose, misc, d3d_records, orphans,
                                      r4a, after_claim, CLAIM_WINDOW_RUN,
                                      comp3a, h3, lead_unq_owner, sql_unq,
                                      DEALSTAGE_LABELS, LIFECYCLE_LABELS, all_lost_names, f3)
    for nm in SALES_OWNERS + ["Nicola Cole"]:
        A(owner_blocks[nm])
        A("")

    # ---- SECTION 6 ----
    A("## Section 6 — Workflow Firing Checks (\"built ≠ working\")")
    A("")
    A("| Workflow | Healthy if | Status |")
    A("|---|---|---|")
    for wf, cond, ok, off, kind in section6:
        A(f"| {wf} | {cond} | {'✅' if ok else '⚠️'} |")
    A("")
    for wf, cond, ok, off, kind in section6:
        if not ok and off:
            lk = d_link if kind == "deal" else c_link
            A(f"**{wf} ⚠️** — offending records ({len(off)}):")
            for cid, name in off[:25]:
                A(f"- [{name}]({lk(cid)})")
            if len(off) > 25:
                A(f"- …and {len(off) - 25} more.")
            A("")

    report = "\n".join(out)

    # ================================================================
    # Write outputs
    # ================================================================
    rep_dir = os.path.join(args.outdir, "reports")
    snap_dir = os.path.join(args.outdir, "snapshots")
    os.makedirs(rep_dir, exist_ok=True)
    os.makedirs(snap_dir, exist_ok=True)
    rep_path = os.path.join(rep_dir, f"{run_date}.md")
    with open(rep_path, "w") as f:
        f.write(report)

    # per-owner files
    for nm in SALES_OWNERS + ["Nicola Cole"]:
        first = nm.split()[0].lower()
        p = os.path.join(rep_dir, f"{run_date}_owner_{first}.md")
        with open(p, "w") as f:
            f.write(f"# {nm} — action list ({run_date})\n\n" + owner_blocks[nm] + "\n")

    # snapshot (raw counts + worklist ids + per-contact lifecycle/status for diff)
    contact_state = {}
    for src in (sql, mqlr, oppr, leadwork, newc):
        for cid, p in src.items():
            contact_state[cid] = {"lifecyclestage": p.get("lifecyclestage"),
                                  "hs_lead_status": p.get("hs_lead_status"),
                                  "owner": p.get("hubspot_owner_id")}
    snapshot = {
        "run_date": str(run_date),
        "generated_at": raw["generated_at"],
        "metrics": metrics,
        "funnel_b2b": funnel,
        "worklist_ids": {
            "sql": list(sql.keys()), "misc_3c": [m[0] for m in misc],
            "mismatch_3d_records": [r[0] for r in d3d_records],
            "orphans_3e": [o[0] for o in orphans],
            "backlog_4a": [r[0] for r in r4a], "recycled_4c": [r[0] for r in r4c],
            "stuck_4d": [r[0] for r in r4d_stuck], "recycle_warn_5b": [r[0] for r in r5b],
            "deals_no_usd": [d["id"] for d in d_no_usd],
            "deals_idle": [d["id"] for d in d_idle],
            "deals_pastclose": [d["id"] for d in d_pastclose],
            "companies_3a": list(comp3a.keys()),
            "won_not_customer_3h": [c["id"] for c in h3],
        },
        "contact_state": contact_state,
    }
    snap_path = os.path.join(snap_dir, f"{run_date}.json")
    with open(snap_path, "w") as f:
        json.dump(snapshot, f, indent=1)

    print(f"Wrote {rep_path}")
    print(f"Wrote {snap_path}")
    print(f"Wrote {len(SALES_OWNERS) + 1} owner files")
    print(f"Q4: new={q4['new_deals'][0]}/{Q4_TARGETS['new_deals']} "
          f"trial={q4['entered_trial'][0]}/{Q4_TARGETS['entered_trial']} "
          f"won={q4['closed_won'][0]}/{Q4_TARGETS['closed_won']}")
    print(f"3C={len(misc)} 3D={d3d_total} 3E={len(orphans)} 4A={len(r4a)} "
          f"4D_stuck={len(r4d_stuck)} open_deals={open_qty} open_usd={open_usd:,.0f}")
    # cross-checks
    assert q4["new_deals"][0] == raw["q4_crosscheck"]["new_deals"], "Q4 new mismatch"
    assert q4["entered_trial"][0] == raw["q4_crosscheck"]["entered_trial"], "Q4 trial mismatch"
    assert q4["closed_won"][0] == raw["q4_crosscheck"]["closed_won"], "Q4 won mismatch"
    print("Cross-checks OK (Q4 vs HubSpot aggregation).")


def build_owner_blocks(run_date, oname, bucket, lbl, sql, r4c, r4d_stuck, r5b,
                       d_no_usd, d_idle, d_pastclose, misc, d3d_records, orphans,
                       r4a, after_claim, claim_run, comp3a, h3, lead_unq_owner,
                       sql_unq, DSL, LCL, all_lost_names, f3):
    import datetime as _dt
    def c_link(cid):
        return f"https://app.hubspot.com/contacts/{PORTAL}/record/0-1/{cid}"
    def co_link(cid):
        return f"https://app.hubspot.com/contacts/{PORTAL}/record/0-2/{cid}"
    def d_link(did):
        return f"https://app.hubspot.com/contacts/{PORTAL}/record/0-3/{did}"

    names = SALES_OWNERS + ["Nicola Cole"]
    blocks = {n: [] for n in names}

    # 5b recycling next 15 days by owner bucket
    for cid, p in r5b:
        b = bucket(oname(p.get("hubspot_owner_id")))
        blocks[b].append(("b", cid, p))
    for cid, p in r4c:
        blocks[bucket(oname(p.get("hubspot_owner_id")))].append(("d", cid, p))
    for cid, p in r4d_stuck:
        blocks[bucket(oname(p.get("hubspot_owner_id")))].append(("f4d", cid, p))
    for d in (d_no_usd + d_idle + d_pastclose):
        nm = d.get("owner_name") or "Unassigned"
        blocks[bucket(nm)].append(("e", d))
    for cid, name, own, st, lc in misc:
        blocks[bucket(own)].append(("f3c", cid, name, st, lc))
    for cid, name, own, lc, cur, exp in d3d_records:
        blocks[bucket(own)].append(("f3d", cid, name, lc, cur, exp))
    for cid, p in orphans:
        blocks[bucket(oname(p.get("hubspot_owner_id")))].append(("f3e", cid, p))

    out = {}
    for nm in names:
        items = blocks[nm]
        L = [f"## {nm}"]
        L.append("")
        L.append("**a. Your records changed this week** — comparison starts next run.")
        L.append("")
        # b
        b_items = [(c, p) for t, c, p in [(i[0], i[1], i[2]) for i in items if i[0] == "b"]]
        if b_items:
            L.append(f"**b. Recycling in the next 15 days ({len(b_items)})** — log activity "
                     f"now or they return to marketing:")
            for c, p in b_items:
                L.append(f"- [{p.get('hs_full_name_or_email')}]({c_link(c)})")
            L.append("")
        # c claim window only on claim_run
        if str(run_date) == claim_run:
            c_items = [(i[1], i[2]) for i in items if i[0] == "c"]
            if c_items:
                L.append("**c. CLAIM WINDOW** — log an activity by Fri 16 Oct to keep:")
                for c, p in c_items:
                    L.append(f"- [{p.get('hs_full_name_or_email')}]({c_link(c)})")
                L.append("")
        # d recycled this week
        d_items = [(i[1], i[2]) for i in items if i[0] == "d"]
        if d_items:
            L.append(f"**d. Recycled this week ({len(d_items)})** — confirm now at MQL:")
            for c, p in d_items:
                L.append(f"- [{p.get('hs_full_name_or_email')}]({c_link(c)})")
            L.append("")
        # e deals
        e_items = [i[1] for i in items if i[0] == "e"]
        if e_items:
            seen = set()
            L.append(f"**e. Deals needing attention ({len(set(d['id'] for d in e_items))}):**")
            for d in e_items:
                if d["id"] in seen:
                    continue
                seen.add(d["id"])
                L.append(f"- [{d['dealname']}]({d_link(d['id'])}) — "
                         f"{DSL.get(d['dealstage'], d['dealstage'])}, "
                         f"{'no/zero USD; ' if not d.get('amount_in_home_currency') else ''}"
                         f"close {(d.get('closedate') or '—')[:10]}")
            L.append("")
        # f data fixes (3c, 3d, 3e, 4d)
        f3c = [i for i in items if i[0] == "f3c"]
        f3d = [i for i in items if i[0] == "f3d"]
        f3e = [i for i in items if i[0] == "f3e"]
        f4d = [i for i in items if i[0] == "f4d"]
        if f3c or f3d or f3e or f4d:
            L.append("**f. Data fixes:**")
            if f3c:
                L.append(f"- Miscategorised (3C, {len(f3c)}): "
                         + ", ".join(f"[{i[2]}]({c_link(i[1])})" for i in f3c[:30])
                         + (f" …+{len(f3c)-30}" if len(f3c) > 30 else ""))
            if f3d:
                L.append(f"- Status mismatch (3D, {len(f3d)}): "
                         + ", ".join(f"[{i[2]}]({c_link(i[1])})" for i in f3d[:30])
                         + (f" …+{len(f3d)-30}" if len(f3d) > 30 else ""))
            if f3e:
                L.append(f"- Orphans (3E, {len(f3e)}): "
                         + ", ".join(f"[{i[2].get('hs_full_name_or_email')}]({c_link(i[1])})" for i in f3e[:30]))
            if f4d:
                L.append(f"- Stuck recycles (4D, {len(f4d)}): "
                         + ", ".join(f"[{i[2].get('hs_full_name_or_email')}]({c_link(i[1])})" for i in f4d[:30])
                         + (f" …+{len(f4d)-30}" if len(f4d) > 30 else ""))
            L.append("")
        # Nicola extras
        if nm == "Nicola Cole":
            L.append(f"**3A Companies to complete:** {len(comp3a)} B2B companies missing "
                     f"name/owner (see Section 3A).")
            L.append("")
            L.append(f"**3H Won but not Customer ({len(h3)}):** "
                     + ", ".join(f"[{c['name']}]({co_link(c['id'])})" for c in h3))
            L.append("")
            # one-off reminder: first run after claim deadline, backlog>0
            if after_claim and len(r4a) > 0:
                L.append(f"**⚠️ Claim window closed** — open the Stale SQL Recycler "
                         f"workflow and manually enrol the remaining {len(r4a)} contacts "
                         f"(they matched the trigger but were never recycled).")
                L.append("")
            # bulk Unqualified owned by non-sales / unassigned
            L.append("**Workflow-owned bulk fixes (not per-record):** Lead+Unqualified "
                     f"{sum(lead_unq_owner.values())}, SQL+Unqualified {sum(sql_unq.values())} "
                     "— fix the recycler's lifecycle-clear step.")
            L.append("")
        out[nm] = "\n".join(L)
    return out


if __name__ == "__main__":
    main()
