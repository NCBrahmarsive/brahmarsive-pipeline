# brahmarsive-pipeline

Weekly B2B pipeline & MQL-health routine, sourced from HubSpot.
**Process version: Oct 2026.**

## What it produces (each run)

- `snapshots/YYYY-MM-DD.json` — raw pulled data + every worklist id, plus each
  contact's lifecycle/lead-status (for next week's 5a diff) and each deal's stage
  (for stage-move detection).
- `reports/YYYY-MM-DD.md` — the full report: Q4 scorecard, headline flags, and
  Sections 1–6.
- `reports/YYYY-MM-DD_owner_<first>.md` — one Section-5 block per sales owner
  (+ Nicola), ready to paste into email.

Each run loads the most recent previous snapshot and shows week-on-week movement.

## Scope & join rules (enforced in `pipeline.py`)

- **B2B only, everywhere.** Contacts `customer_type = B2B`; companies
  `customer_type__cloned_ = B2B`.
- **Two bases, never mixed.** Any contact/SQL count comes from the CONTACT
  object; any pipeline value comes from DEALS, rolled up at company level. The
  company object never feeds contact/SQL counts.
- **Deal USD value = `amount_in_home_currency`.** If empty or 0, the deal is
  FLAGGED — never fall back to raw `amount`. Raw amount + currency are secondary
  reference only.
- **Contact→company joins are done in `pipeline.py`** from pulled scalar ids
  (`associatedcompanyid`, company `id`/`createdate`), because contact→company
  cross-object filters don't work in the MCP SQL layer.
- **Lead status uses LABELS** resolved from the pulled `lead_status_map`
  (statuses are mixed label/code in HubSpot, e.g. "Contacted" is stored as
  `CONNECTED`).
- **"New" = created in the last 7 days.** Owners resolved to names via the
  `users` object (`hs_internal_user_id` == `hubspot_owner_id`); no owner shows as
  "Unassigned".

## Data source

This script **never fetches live.** The weekly data is pulled via the HubSpot
MCP tools into `raw_input.json` (schema in the routine spec), then:

```bash
python3 pipeline.py --input raw_input.json [--date YYYY-MM-DD] [--outdir .]
```

The script validates the input is in the Oct-2026 schema and aborts if a data
guard trips (company/contact query returned 0, or `lead_status_map` is missing a
label used by the lifecycle rules).

After the report is written, render the DOCX:

```bash
pandoc reports/YYYY-MM-DD.md -o reports/YYYY-MM-DD.docx \
  --reference-doc=templates/pipeline_report_template.docx
```

## Editable constants

All tunables (deal-stage labels & order, sales owners, valid-status-by-lifecycle,
recycle/idle thresholds, claim window, Q4 targets) live at the top of
`pipeline.py`.

## Schedule

Runs weekly, on the same cadence as the `brahmarsive-ci` routine.
