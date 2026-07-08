# SuperCompare

Independent comparison of every APRA-regulated MySuper product. No fund pays
to appear; default order is alphabetical; methodology on the page footer.

## Data pipeline
- `python ingest.py fetch` — downloads APRA sources (MySuper quarterly
  workbooks, QSPS Performance workbook + Historical performance CSV, CPPP).
- `python ingest.py build` — produces `data/funds.json` (site input).
- `python ingest.py verify` / `gaps` / `probe` — validation & diagnostics.

Returns are APRA "Net return (rep member)": net of investment fees and taxes,
before administration fees (validated against funds' published figures).
Back-tests deduct administration fees at the member's running balance.

## Site
`site/index.html` — zero-dependency vanilla JS; loads `funds.json`.
Local preview: `python -m http.server 8000` from the repo root, then open
http://localhost:8000/site/

## Refresh cadence
APRA publishes quarterly. `.github/workflows/refresh.yml` re-runs the
pipeline and commits a new `funds.json`; Cloudflare Pages redeploys on push.
