#!/usr/bin/env python3
"""
Assemble raw_input.json for pipeline.py from the HubSpot pulls in pulls/.

Data was pulled via the HubSpot MCP SQL layer (query_crm_data) because direct
egress to api.hubapi.com is blocked in this environment. Large results were
written to per-dataset folders:

  pulls/contacts/*.txt   B2B contacts (customer_type = B2B)         (JSON results)
  pulls/companies/*.txt  B2B companies (customer_type__cloned_=B2B) (JSON results)
  pulls/sql/sql_all.txt  ALL-customer-type SQL contacts             (JSON results)
  pulls/deals/deals.tsv  B2B-scoped deals (COMPANY.customer_type__cloned_=B2B)

Owners and the lead-status value->label map are captured at the top of this file
from the definitions read live this run (users object + hs_lead_status property).
Every join from contact to company is left to pipeline.py; here we only emit the
scalar associatedcompanyid per contact.
"""
import csv
import datetime as dt
import glob
import json
import sys

GENERATED_AT = dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()

# --- Owner id -> name (hubspot_owner_id == users.hs_internal_user_id) ----------
OWNERS = {
    "101183194": "Betty Thomas",
    "97398549": "Hari Haran",
    "96259786": "Mokesh Kumarasamy",
    "87058564": "Al Mufeed Khazi",
    "90325421": "Aksharaa Parameswaran",
    "90325392": "Panthalarajakumaran Kamaraj",
    "87318803": "Biju Rajesh",
    "87318764": "Jack Makhlouf",
    "85402717": "Vangili Palaniappan",
    "84004493": "Theo Zirogiannis",
    "84004434": "Anup Ghoshal",
    "83361077": "Vrinda Vinod",
    "83249199": "Ramjee Jadu",
    "83228721": "Nicola Cole",
}

# --- hs_lead_status value -> label (read live via get_properties this run) ------
LEAD_STATUS_MAP = {
    "NEW": "New Lead",
    "Marketing Engaged": "Marketing Engaged",
    "MQL": "MQL",
    "Attempted to Contact": "Attempted to Contact",
    "CONNECTED": "Contacted",
    "Qualified": "Qualified",
    "IN_PROGRESS": "In Progress",
    "PROPOSAL_REQUEST": "Proposal Request",
    "UNQUALIFIED": "Unqualified",
    "FUTURE_LEAD": "Future Lead",
    "Onboarded Partner": "Onboarded Partner",
    "Customer": "Customer",
}

EXPECTED_CONTACTS = 3795
EXPECTED_COMPANIES = 2015
EXPECTED_DEALS = 87


def _iso(props, name):
    """Prefer the *_iso rendering query_crm_data adds; fall back to raw."""
    v = props.get(name + "_iso")
    if v:
        return v
    v = props.get(name)
    return v if v else None


def _num(props, name):
    v = props.get(name)
    if v in (None, "", "Unassigned"):
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _contact_name(p):
    n = p.get("hs_full_name_or_email")
    if n:
        return n
    fn = (p.get("firstname") or "").strip()
    ln = (p.get("lastname") or "").strip()
    full = (fn + " " + ln).strip()
    if full:
        return full
    return p.get("email") or p.get("hs_object_id")


def load_json_records(pattern):
    """Yield the properties dict of every record across matching JSON pull files."""
    for f in sorted(glob.glob(pattern)):
        doc = json.load(open(f))
        for r in doc.get("results", []):
            yield json.loads(r["content"]).get("properties", {})


def build_contacts():
    out = {}
    for p in load_json_records("pulls/contacts/*.txt"):
        cid = p.get("hs_object_id")
        if not cid:
            continue
        out[cid] = {
            "id": cid,
            "name": _contact_name(p),
            "lifecyclestage": p.get("lifecyclestage"),
            "hs_lead_status": p.get("hs_lead_status"),
            "createdate": _iso(p, "createdate"),
            "notes_last_updated": _iso(p, "notes_last_updated"),
            "notes_last_contacted": _iso(p, "notes_last_contacted"),
            "associatedcompanyid": p.get("associatedcompanyid"),
            "recycled_date": _iso(p, "recycled_date"),
            "unqualified_reason": p.get("unqualified_reason"),
            "num_associated_deals": _num(p, "num_associated_deals"),
            "date_entered_sql": _iso(p, "hs_v2_date_entered_salesqualifiedlead"),
            "date_entered_mql": _iso(p, "hs_v2_date_entered_marketingqualifiedlead"),
            "owner_id": p.get("hubspot_owner_id"),
            "b2b_contact_lead_score_combined": _num(p, "b2b_contact_lead_score_combined"),
        }
    return list(out.values())


def build_sql_all():
    out = {}
    for p in load_json_records("pulls/sql/*.txt"):
        cid = p.get("hs_object_id")
        if not cid:
            continue
        out[cid] = {
            "id": cid,
            "name": _contact_name(p),
            "customer_type": p.get("customer_type"),
            "hs_lead_status": p.get("hs_lead_status"),
            "createdate": _iso(p, "createdate"),
            "notes_last_updated": _iso(p, "notes_last_updated"),
            "recycled_date": _iso(p, "recycled_date"),
            "owner_id": p.get("hubspot_owner_id"),
        }
    return list(out.values())


def build_companies():
    out = {}
    for p in load_json_records("pulls/companies/*.txt"):
        cid = p.get("hs_object_id")
        if not cid:
            continue
        out[cid] = {
            "id": cid,
            "name": p.get("name"),
            "createdate": _iso(p, "createdate"),
            "owner_id": p.get("hubspot_owner_id"),
            "original_source": p.get("hs_analytics_source"),
            "created_by": p.get("hs_created_by_user_id"),
            "lifecyclestage": p.get("lifecyclestage"),
            "company_type": p.get("type"),
        }
    return list(out.values())


def _d(v):
    """Normalise a deal date cell (YYYY-MM-DD / Unassigned / blank) to str|None."""
    if v in (None, "", "Unassigned"):
        return None
    return v


def build_deals():
    out = []
    with open("pulls/deals/deals.tsv") as fh:
        for r in csv.DictReader(fh, delimiter="\t"):
            amt = r.get("amount")
            amt = None if amt in (None, "", "Unassigned") else float(amt)
            home = r.get("amount_in_home_currency")
            home = None if home in (None, "", "Unassigned") else float(home)
            out.append({
                "id": r["deal_id"],
                "dealname": r.get("dealname"),
                "dealstage": r.get("dealstage"),
                "amount": amt,
                "amount_in_home_currency": home,
                "deal_currency_code": r.get("deal_currency_code") or None,
                "createdate": _d(r.get("createdate")),
                "closedate": _d(r.get("closedate")),
                "hs_lastmodifieddate": _d(r.get("hs_lastmodifieddate")),
                "notes_last_updated": _d(r.get("notes_last_updated")),
                "hs_is_closed": r.get("hs_is_closed"),
                "hs_v2_date_entered_current_stage": _d(r.get("entered_current_stage")),
                "date_entered_trial": _d(r.get("entered_presentationscheduled")),
                "company_id": _d(r.get("company_id")),
                "owner_id": r.get("hubspot_owner_id") or None,
            })
    return out


def main():
    contacts = build_contacts()
    sql_all = build_sql_all()
    companies = build_companies()
    deals = build_deals()

    # --- hard guards (spec: raise on wrong-shaped pulls) ----------------------
    problems = []
    if len(contacts) != EXPECTED_CONTACTS:
        problems.append(f"contacts_b2b={len(contacts)} expected {EXPECTED_CONTACTS}")
    if len(companies) != EXPECTED_COMPANIES:
        problems.append(f"companies_b2b={len(companies)} expected {EXPECTED_COMPANIES}")
    if len(deals) != EXPECTED_DEALS:
        problems.append(f"deals_b2b={len(deals)} expected {EXPECTED_DEALS}")
    if not sql_all:
        problems.append("sql_all_types empty")
    if problems:
        sys.exit("ASSEMBLER GUARD FAILED: " + "; ".join(problems))

    payload = {
        "generated_at": GENERATED_AT,
        "window_days": 7,
        "idle_days": [30, 60],
        "source": "hubspot (MCP SQL pull, pre-assembled)",
        "lead_status_map": LEAD_STATUS_MAP,
        "owners": OWNERS,
        "contacts_b2b": contacts,
        "sql_all_types": sql_all,
        "companies_b2b": companies,
        "deals_b2b": deals,
    }
    with open("raw_input.json", "w") as fh:
        json.dump(payload, fh, indent=1)
    print(f"contacts_b2b   : {len(contacts)}")
    print(f"sql_all_types  : {len(sql_all)}")
    print(f"companies_b2b  : {len(companies)}")
    print(f"deals_b2b      : {len(deals)}")
    print("wrote raw_input.json")


if __name__ == "__main__":
    main()
