# brahmarsive-pipeline

Weekly **B2B** pipeline & MQL-health report, sourced from HubSpot. Process
version: **Oct 2026** (lifecycle ↔ lead-status rules, rebuilt recycler check,
owner action lists, workflow firing checks).

## What it produces (each run)

- `snapshots/YYYY-MM-DD.json` — machine snapshot: metrics, funnel, every
  worklist's record ids, and each pulled contact's lifecycle + lead status
  (so next week's "records changed this week" diff works).
- `reports/YYYY-MM-DD.md` — Q4 scorecard, headline flags, Sections 1–6.
- `reports/YYYY-MM-DD_owner_<first>.md` — one Section-5 block per sales owner
  (Theo, Jack, Anup, Biju) plus Nicola, ready to paste into an email.
- `reports/YYYY-MM-DD.docx` — the main report via
  `pandoc … --reference-doc=templates/pipeline_report_template.docx`.

## Scope & field rules (non-negotiable)

- **B2B only, everywhere.** Contacts: `customer_type = B2B`. Companies:
  `customer_type__cloned_ = B2B` (never `customer_type` on a company — it
  silently fails).
- **Two bases, never mixed.** Every contact/SQL count comes from the CONTACT
  object; all pipeline value comes from DEALS. A company at the SQL *stage* is
  not an SQL *contact* (B2B contacts at SQL ≈ 404; companies at SQL ≈ 322 —
  don't confuse them).
- **Deal value is USD** via `amount_in_home_currency`. Raw `amount` +
  `deal_currency_code` are shown only as secondary reference; a deal with empty
  or zero `amount_in_home_currency` is flagged, never back-filled from `amount`.
- **Lead status is mixed-format** (labels and codes). At run time the
  `hs_lead_status` property definition is read into a value→label map and every
  rule matches on the LABEL. Note the portal label for value `NEW` is
  **"New Lead"** (the spec shorthand "New").
- **Cross-object joins:** deal→B2B scoping uses `COMPANY.customer_type__cloned_`
  in the MCP SQL layer (works). Contact→company joins are done in `pipeline.py`
  from each contact's scalar `associatedcompanyid` (the SQL cross-object
  predicate silently returns the full set).

## Data path

Direct egress to `api.hubapi.com` is blocked in the run environment, so data is
pulled through the HubSpot MCP tools and assembled into `raw_input.json`:
aggregations for counts, targeted pulls for the (small) exception worklists.
The two large systemic "Unqualified at the wrong lifecycle" buckets are carried
as owner-level counts (the remedy is a workflow fix, not per-record edits).

```bash
python3 pipeline.py --input raw_input.json      # never run without --input
```

The HubSpot token is never read, printed, or committed by this script.

## Report sections

- **Q4 scorecard** — new deals / entered-trial / closed-won vs target & pace.
- **Headline flags** — workflow checks, stage moves, idle %, mismatches, stuck
  recycles, deals past close / missing USD, ownerless new accounts.
- **1** Current pipeline (by stage, by owner, moved vs updated this week).
- **2** New pipeline (new companies, new contacts on existing vs new accounts,
  SQLs by owner — the true SQL total).
- **3** Hygiene worklist: 3A companies to complete, 3B deal hygiene,
  3C miscategorised, 3D status mismatches, 3E orphans, 3F lost-deal leftovers,
  3G MQL follow-up, 3H won-but-not-customer.
- **4** Recycler health: 4A trigger-match backlog, 4C recycled this week,
  4D stuck recycles / re-promotions.
- **5** Owner action lists (one block per sales owner + Nicola).
- **6** Workflow firing checks ("built ≠ working").

## Schedule

Weekly, same cadence as the `brahmarsive-ci` routine.
