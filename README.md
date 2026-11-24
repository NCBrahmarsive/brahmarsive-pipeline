# brahmarsive-pipeline

Weekly **B2B pipeline & MQL-health** report, sourced from HubSpot (portal 50467095).
Process version **Oct 2026**.

## What it produces (each run, for run date `D`)

- `snapshots/D.json` — raw metrics, every worklist's record ids, and each
  contact's lifecycle + lead status (so next week's "changed this week" diff works).
- `reports/D.md` — Q4 scorecard, headline flags, and Sections 1–6.
- `reports/D_owner_<first>.md` — one paste-ready Section-5 block per owner.
- `reports/D.docx` — the report rendered via pandoc + the committed template.

Each run loads the most recent **comparable** prior snapshot (same schema) and
shows week-on-week deltas; the first run of a new schema notes that comparison
starts next run.

## Scope & join rules (non-negotiable)

- **B2B only.** Contacts `customer_type = B2B`; companies
  `customer_type__cloned_ = B2B` (`customer_type` silently fails on companies).
- **Two bases, never mixed.** Every contact / SQL count comes from the **contact**
  object; every pipeline value comes from **deals** (`amount_in_home_currency`,
  USD) rolled up via the deal's B2B company. Companies never feed SQL counts
  (companies-at-SQL ≈ 322 is *not* the SQL total; B2B SQL **contacts** = the truth).
- **Deal value is always `amount_in_home_currency`.** Raw `amount` +
  `deal_currency_code` are secondary reference only; a deal with empty/zero home
  value is **flagged (3B i)**, never back-filled from raw amount.
- **Deals → B2B** via cross-object `WHERE COMPANY.customer_type__cloned_ = 'B2B'`
  (works in the MCP SQL layer). **Contact → company** cross-object filters do
  *not* work there, so each contact's scalar `associatedcompanyid` is pulled and
  every contact↔company join is done in `pipeline.py`.
- **Lead status is mixed-format** (labels like `Attempted to Contact` and codes
  like `CONNECTED`→"Contacted", `NEW`→"New Lead"). The value→label map is read
  live from the `hs_lead_status` definition each run; all rules match on labels.

## Data path

Direct egress to `api.hubapi.com` is blocked in the run environment, so data is
pulled through the **HubSpot MCP SQL layer** (`query_crm_data`, paginated at 500
rows/page; large results land in per-dataset folders under `pulls/`, git-ignored).
`build_raw_input.py` assembles those pulls into `raw_input.json` (the exact schema
`pipeline.py` consumes) and hard-fails if a pull is the wrong size.

```bash
python3 build_raw_input.py           # pulls/  ->  raw_input.json
python3 pipeline.py --input raw_input.json
pandoc reports/<D>.md -o reports/<D>.docx \
  --reference-doc=templates/pipeline_report_template.docx
```

Owners and the lead-status map captured for a run live at the top of
`build_raw_input.py`; editable thresholds/targets live at the top of `pipeline.py`.

## Report contents

1. **Q4 scorecard** — new deals / entered-trial / closed-won vs target & pace.
2. **Headline flags** — workflow health, stage moves, idle %, SQL-untouched %,
   miscategorised, mismatches, stuck recycles, past-close, zero-USD, etc.
3. **Section 1** current pipeline (by stage, by owner, moved/updated).
4. **Section 2** new pipeline (new companies, new contacts on existing accounts,
   SQLs by owner — the true contact-only SQL total).
5. **Section 3** data-hygiene worklist (3A–3H).
6. **Section 4** recycler health (4A trigger backlog, 4C recycled, 4D stuck).
7. **Section 5** per-owner action lists (sales owners + a Nicola catch-all).
8. **Section 6** workflow firing checks ("built ≠ working").

## Schedule

Weekly, same cadence as the `brahmarsive-ci` routine.
