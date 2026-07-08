#!/usr/bin/env python3
"""
ingest.py — SuperCompare data pipeline
=======================================
Turns APRA's published spreadsheets into the site's dataset (funds.json + SQLite).

Stages (run in order the first time):

    python ingest.py fetch      # scrape APRA landing pages, download raw files
    python ingest.py inspect    # print sheet names + header candidates per file
    python ingest.py build      # parse -> normalise -> lineage -> outputs
    python ingest.py all        # fetch + build (once mapping is settled)

Outputs:
    data/raw/                   downloaded APRA files (kept for audit)
    data/super.db               SQLite database (schema.sql subset)
    data/funds.json             exactly the shape the website consumes

Design notes
------------
* APRA serves CSVs as application/octet-stream — we parse by file EXTENSION.
* File URLs embed the publication month (/sites/default/files/2025-08/...):
  we scrape the landing page for current links each run, never hard-code.
* XLSX internals (sheet names, header rows) can shift between editions, so all
  column expectations live in MAPPING below. If APRA renames a column, `build`
  fails LOUDLY with the exact file/sheet and tells you to run `inspect`;
  fixing it is a one-line edit to the candidates list.
* Merger lineage comes from lineage_seed.csv (hand-curated). VERIFY the dates
  against fund announcements before going live — they are best-effort seeds.
"""

from __future__ import annotations
import csv
import json
import re
from urllib.parse import urljoin
import sqlite3
import sys
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import pandas as pd

try:
    import requests
    from bs4 import BeautifulSoup
except ImportError:  # fetch stage only; build/inspect work without network libs
    requests = None
    BeautifulSoup = None

# --------------------------------------------------------------------------- paths
ROOT = Path(__file__).resolve().parent
RAW = ROOT / "data" / "raw"
OUT = ROOT / "data"
LINEAGE_CSV = ROOT / "lineage_seed.csv"

# --------------------------------------------------------------------------- sources
LANDING_PAGES = {
    # key: (landing URL, [regexes a matching file link must satisfy], expected ext)
    "qmys_current": (
        "https://www.apra.gov.au/quarterly-superannuation-statistics",
        [r"mysuper", r"statistics"],
        ".xlsx",
    ),
    "qmys_backseries": (
        "https://www.apra.gov.au/quarterly-superannuation-statistics",
        [r"mysuper", r"backseries"],
        ".xlsx",
    ),
    # APRA stopped publishing per-quarter returns in the MySuper workbook after
    # Sep-2023; recent quarters live in the successor Quarterly Superannuation
    # Product Statistics, on its OWN landing page, split into three files —
    # we want the ~33MB "Performance" workbook (MySuper + choice products).
    # This page appears to render its file links client-side, so a scan by a
    # plain HTTP client can come up empty; the 4th element is a known direct
    # URL used as fallback (dated path — update each quarter if scan fails).
    "qsps_current": (
        "https://www.apra.gov.au/quarterly-superannuation-product-statistics",
        [r"product\s*(statistics|publication)", r"performance"],
        ".xlsx",
    ),
    # The QSPS Performance workbook carries only the trailing ~5 quarters; the
    # older QSPS quarters (Dec-2023 .. Dec-2024 gap) live in the flat
    # "Historical performance" CSV on the same landing page (~70MB).
    "qsps_history": (
        "https://www.apra.gov.au/quarterly-superannuation-product-statistics",
        [r"historical", r"performance"],
        ".csv",
    ),
    "cppp_mysuper_csv": (
        "https://www.apra.gov.au/mysuper-product-performance",
        [r"cppp", r"mysuper"],
        ".csv",
    ),
}

# --------------------------------------------------------------------------- mapping
# Column-name CANDIDATES per logical field. Matching is case/space-insensitive
# substring, so "MySuper product name " (trailing space, changed case) still hits.
# If build() can't resolve a field it prints the sheet's actual columns and exits.
MAPPING = {
    "cppp": {
        "fund":        ["rse name"],
        "trustee":     ["rse licensee"],
        "product":     ["mysuper product name", "product name"],
        "lifecycle":   ["lifecycle stage name", "lifecycle stage"],
        "is_lifecycle":["single strategy / lifecycle", "lifecycle indicator"],
        "growth_pct":  ["strategic growth asset allocation", "growth asset"],
        "test_result": ["pass / fail", "pass/fail", "performance test outcome"],
        "test_measure":["performance test measure"],
        "gross_flag":  ["gross of tax"],  # optional; may appear as footnote flag col
        # fees CHARGED at 5 representative balances (total = admin+advice+inv+txn).
        # Full 'account balance' suffix included so canon('$25,000...') can never
        # substring-match the $250,000 column.
        "fee_10k":  ["total fees and costs charged ($10,000 account balance"],
        "fee_25k":  ["total fees and costs charged ($25,000 account balance"],
        "fee_50k":  ["total fees and costs charged ($50,000 account balance"],
        "fee_100k": ["total fees and costs charged ($100,000 account balance"],
        "fee_250k": ["total fees and costs charged ($250,000 account balance"],
        # Admin-only fees (optional): returns are already net of INVESTMENT
        # fees & taxes (validated against published figures), so the backtest
        # must deduct only administration fees at the member's balance.
        "admin_10k":  ["administration fees and costs charged ($10,000 account balance"],
        "admin_25k":  ["administration fees and costs charged ($25,000 account balance"],
        "admin_50k":  ["administration fees and costs charged ($50,000 account balance"],
        "admin_100k": ["administration fees and costs charged ($100,000 account balance"],
        "admin_250k": ["administration fees and costs charged ($250,000 account balance"],
    },
    "qmys": {
        # quarterly returns tables (long format; the loader scans all Table sheets)
        "fund":        ["fund name", "rse name"],
        "product":     ["mysuper product name", "product name"],
        "lifecycle":   ["lifecycle stage name", "lifecycle stage", "lifestage",
                        "life cycle name"],
        "period":      ["period", "quarter", "date"],
        # Priority order matters: 'Net return (rep member) - Quarterly' spans the
        # entire 2013->now range as ONE consistent metric; 'Net investment return'
        # was discontinued after Q3 2023 in the current publication.
        "return_pct":  ["net return (rep member) - quarterly",
                        "quarterly rate of return", "net investment return",
                        "rate of return", "net return"],
    },
}

OPTIONAL_FIELDS = {"lifecycle", "is_lifecycle", "gross_flag", "test_measure", "trustee",
                   "admin_10k", "admin_25k", "admin_50k", "admin_100k", "admin_250k"}

# =============================================================================
# helpers
# =============================================================================
def norm(s) -> str:
    return re.sub(r"\s+", " ", str(s)).strip().lower()

def canon(s) -> str:
    """Aggressive normalisation for column matching: lowercase, strip everything
    but letters/digits. Makes 'Pass / Fail indicator', 'pass_fail_indicator'
    and 'Period*' all comparable — APRA varies punctuation between editions."""
    return re.sub(r"[^a-z0-9]", "", str(s).lower())

def resolve_columns(df: pd.DataFrame, wanted: dict, context: str, strict: bool = True):
    """Map logical field -> actual column name using canon-substring matching.
    strict=True exits loudly on missing required fields; strict=False returns
    None instead (used when scanning sheets that may simply not be the one)."""
    cols = {canon(c): c for c in df.columns}
    out, missing = {}, []
    for fieldname, candidates in wanted.items():
        if fieldname == "sheet_hint":
            continue
        hit = None
        for cand in candidates:
            ccand = canon(cand)
            for ccol, actual in cols.items():
                if ccand and ccand in ccol:
                    hit = actual
                    break
            if hit:
                break
        if hit:
            out[fieldname] = hit
        elif fieldname not in OPTIONAL_FIELDS:
            missing.append((fieldname, candidates))
    if missing:
        if not strict:
            return None
        print(f"\n!! Column mapping failed in {context}")
        print("   Actual columns found:")
        for c in df.columns:
            print(f"     - {c!r}")
        print("   Unresolved fields (edit MAPPING candidates to match):")
        for f_, cand in missing:
            print(f"     - {f_}: tried {cand}")
        sys.exit(1)
    return out

def find_header_row(raw: pd.DataFrame, key_candidates: list[str], max_scan=15) -> int:
    """APRA sheets carry title/blurb rows before the real header. Find the row
    where any key candidate appears (canon-compared), treat it as the header."""
    ckeys = [canon(c) for c in key_candidates]
    for i in range(min(max_scan, len(raw))):
        rowvals = "".join(canon(v) for v in raw.iloc[i].tolist())
        if any(c in rowvals for c in ckeys):
            return i
    return 0

def read_sheet_with_header(path: Path, sheet: str, key_candidates: list[str]) -> pd.DataFrame:
    probe = pd.read_excel(path, sheet_name=sheet, header=None, nrows=20)
    hdr = find_header_row(probe, key_candidates)
    df = pd.read_excel(path, sheet_name=sheet, header=hdr)
    df = df.dropna(how="all").dropna(axis=1, how="all")
    df.columns = [re.sub(r"\s+", " ", str(c)).strip() for c in df.columns]
    return df

def clean_num(v):
    """Numeric cleaning only — NO decimal/percent scaling (see column_scale).
    Must survive ANY cell type: the shape scanner walks every column, including
    Period columns holding pandas Timestamps in the real APRA files."""
    if v is None:
        return None
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(v, bool):          # bool is an int subclass; never a return
        return None
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        s = v.strip()
        # Government-spreadsheet hazards: unicode minus / en-dash as negative
        # sign, non-breaking or thin spaces, footnote markers on revised values
        s = (s.replace("\u2212", "-").replace("\u2013", "-")
               .replace("\xa0", "").replace("\u2009", "").replace("\u202f", ""))
        s = s.replace("%", "").replace(",", "")
        s = re.sub(r"[\*\u2020\u2021\u00a7#\^]+$", "", s).strip()  # trailing * † ‡ § # ^
        if s.lower() in ("", "-", "n/a", "na", "*", "<20", ".."):
            return None
        try:
            return float(s)
        except ValueError:
            return None
    return None                      # Timestamps, datetimes, anything exotic

def column_scale(values) -> float:
    """Decide decimal-vs-percent for a WHOLE column. Per-value guessing is
    unsafe: a genuine 0.25% quarter in a percent-formatted file would be
    misread as a decimal and inflated x100. Uses the 98th percentile of |v|
    rather than the max: in a 200k-row option-level file a single exotic
    option with a >30% quarter must not flip the whole column to percent."""
    v = sorted(abs(x) for x in values if x is not None)
    if not v:
        return 1.0
    p98 = v[min(len(v) - 1, int(0.98 * (len(v) - 1)))]
    return 100.0 if p98 <= 0.30 else 1.0

def parse_quarter(v) -> str | None:
    """Normalise assorted period formats to ISO quarter-end date."""
    if pd.isna(v):
        return None
    if isinstance(v, (pd.Timestamp, date)):
        d = pd.Timestamp(v)
    else:
        s = str(v).strip()
        m = re.match(r"(?:sep|dec|mar|jun)[a-z]*[\s\-]*(\d{4})", s, re.I)
        if m:
            mm = {"mar": "03-31", "jun": "06-30", "sep": "09-30", "dec": "12-31"}[s[:3].lower()]
            return f"{m.group(1)}-{mm}"
        try:
            d = pd.Timestamp(s)
        except Exception:
            return None
    q_end = {3: "03-31", 6: "06-30", 9: "09-30", 12: "12-31"}
    mm = ((d.month - 1) // 3 + 1) * 3
    return f"{d.year}-{q_end[mm]}"

def product_key(fund: str, product: str, lifecycle: str | None) -> str:
    """Canon-based key: 'Aware Super' / 'aware_super' / 'Aware Super*' collapse
    to one unit. Display strings are kept separately on the Unit itself."""
    parts = [canon(fund), canon(product)]
    lc = canon(lifecycle or "")
    if lc and lc not in ("nan", "singlestrategy", "na", "notapplicable"):
        parts.append(lc)
    return "::".join(parts)

# =============================================================================
# fetch
# =============================================================================
def fetch():
    if requests is None:
        sys.exit("fetch needs `pip install requests beautifulsoup4`")
    RAW.mkdir(parents=True, exist_ok=True)
    session = requests.Session()
    session.headers["User-Agent"] = "SuperCompare-ingest/1.0 (independent comparison; contact: you@example.com)"
    for key, spec in LANDING_PAGES.items():
        landing, patterns, ext = spec[0], spec[1], spec[2]
        fallback = spec[3] if len(spec) > 3 else None
        print(f"[fetch] {key}: scanning {landing}")
        try:
            html = session.get(landing, timeout=60).text
        except Exception as e:
            print(f"  !! landing page failed: {e} — skipping {key}")
            continue
        soup = BeautifulSoup(html, "html.parser")
        anchors = [(a.get("href", ""), a.get_text(" ", strip=True)) for a in soup.find_all("a")]

        def matches(h, t):
            if not h.lower().endswith(ext):
                return False
            hay = (h, h.replace("%20", " "), t)  # filenames drift; link TEXT is stable
            return all(any(re.search(p, s, re.I) for s in hay) for p in patterns)

        cand = [h for h, t in anchors if matches(h, t)]
        if not cand:
            same_ext = [(h, t) for h, t in anchors if h.lower().endswith(ext)]
            print(f"  !! scan found no link matching {patterns} with {ext} "
                  f"({len(anchors)} links on page, {len(same_ext)} ending in {ext}):")
            for h, t in same_ext[:6]:
                print(f"       {t[:70]!r} -> ...{h[-80:]}")
            if fallback:
                print("  -> trying known direct URL fallback")
                cand = [fallback]
            else:
                print("     page layout may have changed; paste the links above back for a pattern fix")
                continue
        url = urljoin(landing, cand[0])
        if url.startswith("/"):
            url = "https://www.apra.gov.au" + url
        dest = RAW / f"{key}{ext}"
        print(f"  -> {url}\n     saving {dest}")
        try:
            r = session.get(url, timeout=300)
            r.raise_for_status()
            dest.write_bytes(r.content)      # extension-based; ignore content-type
        except Exception as e:
            print(f"  !! download failed ({e}) — continuing with remaining files")
            continue
    print("[fetch] done. Run `python ingest.py inspect` on first use.")

# =============================================================================
# inspect
# =============================================================================
def inspect():
    for p in sorted(RAW.glob("*")):
        print("=" * 78)
        print(p.name)
        if p.suffix == ".csv":
            df = pd.read_csv(p, nrows=5)
            print("  columns:")
            for c in df.columns:
                print(f"    - {c!r}")
        elif p.suffix == ".xlsx":
            xl = pd.ExcelFile(p)
            print(f"  sheets: {xl.sheet_names}")
            for s in xl.sheet_names[:6]:
                probe = pd.read_excel(p, sheet_name=s, header=None, nrows=8)
                print(f"  --- {s}: first rows ---")
                for i in range(min(6, len(probe))):
                    cells = [str(v)[:26] for v in probe.iloc[i].tolist()[:8]]
                    print("    ", " | ".join(cells))
    print("=" * 78)
    print("Adjust MAPPING candidates in ingest.py if any field names differ, then `build`.")

# =============================================================================
# build
# =============================================================================
@dataclass
class Unit:
    key: str
    fund: str
    product: str
    lifecycle: str | None
    growth: float | None = None
    fees: list | None = None                 # [10k,25k,50k,100k,250k] total %
    test_fails: list = field(default_factory=list)
    gross_of_tax: bool = False
    returns: dict = field(default_factory=dict)   # quarter_end -> pct

def load_cppp(units: dict[str, Unit]):
    path = RAW / "cppp_mysuper_csv.csv"
    if not path.exists():
        sys.exit(f"missing {path} — run fetch first")
    df = pd.read_csv(path)
    df.columns = [re.sub(r"\s+", " ", str(c)).strip() for c in df.columns]
    m = resolve_columns(df, MAPPING["cppp"], f"{path.name}")
    # per-column scale detection (growth 40-95 vs 0.40-0.95; fees 0.3-2 vs 0.003-0.02)
    fee_fields = ("fee_10k", "fee_25k", "fee_50k", "fee_100k", "fee_250k")
    admin_fields = tuple(f for f in ("admin_10k", "admin_25k", "admin_50k",
                                     "admin_100k", "admin_250k") if f in m)
    if len(admin_fields) == 5:
        print("[build] CPPP: administration fee columns found — backtests deduct admin fees only")
    else:
        print("[build] CPPP: admin fee columns NOT found — falling back to total fees (overstates fee drag)")
    scale = {}
    for f_ in ("growth_pct",) + fee_fields + admin_fields:
        vals = [clean_num(v) for v in df[m[f_]]]
        scale[f_] = column_scale(vals)
    # Growth allocation is a share of assets: as a FRACTION it spans 0.3-1.0,
    # which the fee/return-oriented detector (decimals <= 0.30) cannot catch.
    gvals = sorted(abs(x) for x in (clean_num(v) for v in df[m["growth_pct"]]) if x is not None)
    if gvals:
        gp98 = gvals[min(len(gvals) - 1, int(0.98 * (len(gvals) - 1)))]
        scale["growth_pct"] = 100.0 if gp98 <= 1.2 else 1.0
    for _, row in df.iterrows():
        fund, product = str(row[m["fund"]]), str(row[m["product"]])
        if norm(fund) in ("nan", "") or norm(product) in ("nan", ""):
            continue
        lc = str(row[m["lifecycle"]]) if "lifecycle" in m else None
        k = product_key(fund, product, lc)
        u = units.setdefault(k, Unit(k, fund.strip(), product.strip(),
                                     None if not lc or norm(lc) == "nan" else lc.strip()))
        g = clean_num(row[m["growth_pct"]])
        u.growth = None if g is None else g * scale["growth_pct"]
        u.fees = [
            (None if (x := clean_num(row[m[f_]])) is None else x * scale[f_])
            for f_ in fee_fields
        ]
        if len(admin_fields) == 5:
            u.admin_fees = [
                (None if (x := clean_num(row[m[f_]])) is None else x * scale[f_])
                for f_ in admin_fields
            ]
        res = norm(row[m["test_result"]]) if "test_result" in m else ""
        if res.startswith("fail"):
            u.test_fails.append(2025 if "consecutive" not in res else "2024+2025")
        if "gross_flag" in m and norm(row.get(m["gross_flag"], "")) in ("y", "yes", "true", "†"):
            u.gross_of_tax = True
    print(f"[build] CPPP: {len(units)} units with fees/growth/test data")

def ingest_frame(units: dict[str, Unit], df: pd.DataFrame, label: str) -> int:
    """Shared core: resolve fund/product/period columns, pick the returns
    column by value shape, and pour rows into units. Returns rows added
    (0 if the frame doesn't resolve — caller decides whether that matters)."""
    base_wanted = {k: v for k, v in MAPPING["qmys"].items() if k != "return_pct"}
    m = resolve_columns(df, base_wanted, label, strict=False)
    if m is None:
        return 0  # lacks fund/product/period — not a per-product table
    sel = select_returns_column(df)
    if sel is None:
        print(f"[build] {label}: skipped — no column validates as actual quarterly returns")
        return 0
    ret_col, ret_scale = sel
    m["return_pct"] = ret_col
    print(f"[build] {label}: using returns column {ret_col!r}")
    added = 0
    for _, row in df.iterrows():
        q = parse_quarter(row[m["period"]])
        r = clean_num(row[m["return_pct"]])
        if q is None or r is None:
            continue
        r *= ret_scale
        fund, product = str(row[m["fund"]]), str(row[m["product"]])
        if norm(fund) in ("nan", "") or norm(product) in ("nan", ""):
            continue
        lc = str(row[m["lifecycle"]]) if "lifecycle" in m else None
        k = product_key(fund, product, lc)
        u = units.setdefault(k, Unit(k, fund.strip(), product.strip(),
                                     None if not lc or norm(lc) == "nan" else lc.strip()))
        u.returns[q] = r
        added += 1
    if added:
        print(f"[build] {label}: {added} quarter-returns "
              f"(scale x{ret_scale:g}{' — decimals detected' if ret_scale == 100 else ''})")
    return added

def load_quarterly(units: dict[str, Unit], filekey: str):
    """APRA's quarterly workbooks are a family of tables (Table 1a/1b profile,
    2a/2b, 3, ... — paired 'a' single-strategy and 'b' lifecycle variants, and
    the set differs between editions). Rather than guess a sheet name, scan
    EVERY Table sheet and ingest from each one whose columns resolve to
    fund + product + period + return. Profile tables lack a returns column and
    are skipped automatically."""
    path = RAW / f"{filekey}.xlsx"
    if not path.exists():
        why = {"qmys_backseries": "history pre-2020 unavailable",
               "qsps_current": "quarters after Dec-2024 unavailable — run `python ingest.py fetch`"}\
              .get(filekey, "recent quarters unavailable")
        print(f"[build] note: {path.name} missing — skipping ({why})")
        return
    xl = pd.ExcelFile(path)
    table_sheets = [s for s in xl.sheet_names if re.search(r"table", s, re.I)]
    if not table_sheets:
        table_sheets = xl.sheet_names
    hits = []
    for sheet in table_sheets:
        try:
            df = read_sheet_with_header(path, sheet, MAPPING["qmys"]["fund"] + MAPPING["qmys"]["product"])
        except Exception:
            continue
        added = ingest_frame(units, df, f"{path.name} [{sheet}]")
        if added:
            hits.append((sheet, added))
    if not hits:
        print(f"\n!! {path.name}: no sheet resolved to a returns table.")
        print(f"   Sheets scanned: {table_sheets}")
        print("   Run `python ingest.py inspect`, find the table whose header has the")
        print("   quarterly return column, and add its column name to MAPPING['qmys']['return_pct'].")
        sys.exit(1)

def load_qsps_history(units: dict[str, Unit]):
    """Flat CSV backfile of QSPS performance — fills the Dec-2023..Dec-2024 gap
    between the discontinued MySuper workbook and the QSPS workbook's trailing
    quarters. Same machinery as the workbooks, one big frame."""
    path = RAW / "qsps_history.csv"
    if not path.exists():
        print(f"[build] note: {path.name} missing — skipping (Dec-2023..Dec-2024 gap "
              f"unfilled — run `python ingest.py fetch`)")
        return
    df = pd.read_csv(path, low_memory=False)
    # This file is INVESTMENT-OPTION level: one row per option per quarter.
    # Without filtering, every option a product offers (cash, growth, ...)
    # collapses onto the same fund::product key, last row winning. Keep only
    # rows identifiably MySuper; lifecycle stages stay distinct via
    # life_cycle_name (a resolve candidate).
    opt_type_cols = [c for c in df.columns if canon(c) in
                     ("investmentoptioncategory", "investmentoptiontype")]
    prod_type_cols = [c for c in df.columns if canon(c) in
                      ("producttype", "investmentmenutype")]
    name_cols = [c for c in df.columns if canon(c) in
                 ("productname", "investmentoptionname")]
    kept = None
    for group in (opt_type_cols, prod_type_cols, name_cols):
        if not group:
            continue
        mask = pd.Series(False, index=df.index)
        for c in group:
            mask |= df[c].astype(str).str.contains("mysuper", case=False, na=False)
        if mask.any():
            kept = df[mask]
            print(f"[build] {path.name}: {len(df)} option-level rows -> {len(kept)} "
                  f"MySuper rows kept (filtered on {group})")
            break
    if kept is None or kept.empty:
        for c in opt_type_cols + prod_type_cols:
            print(f"   {c!r} values: {list(df[c].dropna().unique())[:10]}")
        print(f"[build] {path.name}: no rows matched 'mysuper' — paste the values above back for a filter fix.")
        return
    # Stage identity: this CSV leaves life_cycle_name empty and carries the
    # stage in investment_option_name ('Aspire 1 Group', 'Focus 2 Group', ...).
    # Coalesce into a column the resolver's top candidate will pick, so option
    # rows stop collapsing onto one product key.
    lc_col = next((c for c in kept.columns if canon(c) == "lifecyclename"), None)
    on_col = next((c for c in kept.columns if canon(c) == "investmentoptionname"), None)
    if on_col:
        def _coal(row):
            v = str(row[lc_col]) if lc_col else ""
            if v.strip().lower() in ("", "nan", "none"):
                v = str(row[on_col])
            return v
        kept = kept.copy()
        kept["Lifecycle stage name"] = kept.apply(_coal, axis=1)
    added = ingest_frame(units, kept, path.name)
    if not added:
        print(f"!! {path.name}: columns did not resolve. Its header is:")
        print("   " + ", ".join(repr(c) for c in list(df.columns)[:30]))
        print("   Paste this back for a one-line candidate fix.")

# Column-name tokens that must never be treated as a quarterly returns series:
# risk measures, targets, benchmarks, identifiers, and ANNUALISED multi-year
# summaries (one/three/five-year columns validate on shape but are the wrong
# frequency). Note: 'member' must NOT be excluded — APRA's actual quarterly
# series is 'Net return (rep member) - Quarterly'; member-count columns are
# already blocked via 'account' and 'number'.
RETURNS_EXCLUDE_TOKENS = ("target", "objective", "risk", "level", "number",
                          "benchmark", "excess", "abn", "asset", "fee", "cost",
                          "allocation", "account", "premium", "annualised",
                          "annualized", "gross", "expense", "benefit",
                          "transaction")

def looks_like_returns(vals) -> bool:
    """Value-shape validation: a genuine quarterly return series spanning years
    (a) contains negative quarters — SRM risk levels and return targets never do,
    (b) sits within ±30 (as % or as decimals pre-scaling, both satisfy this),
    (c) has many distinct values — targets/risk bands are near-constant."""
    v = [x for x in vals if x is not None]
    if len(v) < 8:
        return False
    if not any(x < 0 for x in v):
        return False
    if sum(1 for x in v if abs(x) <= 30) / len(v) < 0.99:
        return False
    if len({round(x, 6) for x in v}) < 10:
        return False
    return True

def select_returns_column(df: pd.DataFrame):
    """Choose the returns column by VALUE SHAPE and COVERAGE, not trust in names.
    A column can pass shape validation yet be dead for recent years (APRA
    discontinued 'Net investment return' after Q3 2023 while keeping old values)
    — so among validating columns, coverage decides. Candidates are tried in
    priority order; the first whose best match covers >=50% of rows wins.
    Fallback: highest-coverage validating column anywhere in the sheet.
    Returns (column_name, scale) or None."""
    n = max(len(df), 1)

    def stats(c):
        vals = [clean_num(v) for v in df[c]]
        return vals, sum(1 for v in vals if v is not None)

    def excluded(c):
        if str(c).lower().startswith("unnamed"):
            return True  # pandas placeholder for a headerless column — never trust
        cc = canon(c)
        return any(t in cc for t in RETURNS_EXCLUDE_TOKENS)

    best = None  # (coverage, col, scale)
    # pass 1 — name-hinted, priority order, coverage-gated
    for cand in MAPPING["qmys"]["return_pct"]:
        ccand = canon(cand)
        local = None
        for c in df.columns:
            if ccand in canon(c) and not excluded(c):
                vals, cov = stats(c)
                if looks_like_returns(vals) and (local is None or cov > local[0]):
                    local = (cov, c, column_scale(vals))
        if local:
            if local[0] >= 0.5 * n:
                return local[1], local[2]
            if best is None or local[0] > best[0]:
                best = local
    # pass 2 — shape scan across the sheet, coverage decides
    for c in df.columns:
        if excluded(c):
            continue
        vals, cov = stats(c)
        if looks_like_returns(vals) and (best is None or cov > best[0]):
            best = (cov, c, column_scale(vals))
    if best:
        return best[1], best[2]
    return None

def _contains(a: str, b: str) -> bool:
    """Canon containment either direction; empty matches only empty."""
    if not a and not b:
        return True
    if not a or not b:
        return False
    return a in b or b in a

def reconcile(units: dict[str, Unit]):
    """CPPP and the quarterly workbooks name the same product differently
    (snake_case vs display case, footnote markers, stage-label variants).
    Canon keys catch punctuation; this pass catches wording: for every CPPP
    unit (has fees, no returns), find the UNIQUE returns-only unit whose
    fund, product and lifecycle stage all containment-match, and merge its
    return series in. Ambiguous or unmatched cases go to data/join_report.csv
    for an alias fix — never guessed."""
    fee_only = [u for u in units.values() if u.fees and not u.returns]
    ret_only = [u for u in units.values() if u.returns and not u.fees]
    merged, extended, ambiguous = 0, 0, []
    taken: set[str] = set()

    def _comb(u):
        return canon(u.product) + canon(u.lifecycle or "")

    def candidates_for(fu):
        # Combined product+stage identity: 'QSuper Lifetime'+'Aspire 1 Group'
        # must equal 'QSuper Lifetime Aspire 1 Group' however the publications
        # split the halves. A product-level unit would containment-match every
        # stage of its product -> ambiguous -> correctly left alone, never
        # filled with an arbitrary stage's series.
        return [
            ru for ru in ret_only
            if ru.key not in taken
            and _contains(canon(fu.fund), canon(ru.fund))
            and _contains(_comb(fu), _comb(ru))
        ]

    # Phase A: CPPP units with no returns at all — adopt a unique full series.
    for fu in fee_only:
        cands = candidates_for(fu)
        if len(cands) == 1:
            ru = cands[0]
            fu.returns.update(ru.returns)
            taken.add(ru.key)
            ru.returns = {}  # consumed — prevents double-counting in lineage/drop stats
            merged += 1
        elif len(cands) > 1:
            ambiguous.append((fu, [c.key for c in cands]))

    # Phase B: CPPP units that HAVE returns (from the qmys workbooks) but whose
    # recent quarters live in a differently-named QSPS series. Extend with
    # missing quarters ONLY — existing values are never overwritten, so the
    # established metric wins wherever both publications overlap.
    for fu in (u for u in units.values() if u.fees and u.returns):
        cands = candidates_for(fu)
        if len(cands) == 1:
            ru = cands[0]
            added = 0
            for q, r in ru.returns.items():
                if q not in fu.returns:
                    fu.returns[q] = r
                    added += 1
            if added:
                extended += 1
            taken.add(ru.key)
            ru.returns = {}
        elif len(cands) > 1:
            ambiguous.append((fu, [c.key for c in cands]))
    print(f"[build] reconcile: {merged} full series merged, {extended} units extended with "
          f"missing quarters; {len(ambiguous)} ambiguous (see join_report)")

    # ---- join report: everything still unmatched, for alias curation --------
    OUT.mkdir(parents=True, exist_ok=True)
    ambiguous_map = {fu.key: cands for fu, cands in ambiguous}
    with (OUT / "join_report.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["side", "fund", "product", "lifecycle_stage", "n_quarters", "note"])
        for fu in fee_only:
            if not fu.returns:
                note = ("AMBIGUOUS between: " + " | ".join(ambiguous_map[fu.key])
                        if fu.key in ambiguous_map else "no returns matched")
                w.writerow(["cppp_no_returns", fu.fund, fu.product, fu.lifecycle or "", 0, note])
        for ru in ret_only:
            if ru.key not in taken:
                w.writerow(["returns_no_fees", ru.fund, ru.product, ru.lifecycle or "",
                            len(ru.returns), "likely closed/merged product, or name mismatch"])
    print(f"[build] wrote {OUT/'join_report.csv'} — review the cppp_no_returns rows")

def load_lineage() -> list[dict]:
    if not LINEAGE_CSV.exists():
        print("[build] no lineage_seed.csv — merger chaining disabled")
        return []
    rows = list(csv.DictReader(LINEAGE_CSV.open()))
    print(f"[build] lineage: {len(rows)} merger/rename events")
    return rows

def apply_lineage(units: dict[str, Unit], lineage: list[dict]):
    """Chain predecessor quarterly returns onto the successor unit where
    treatment allows. Fund-level matching (predecessor fund name substring)."""
    by_fund: dict[str, list[Unit]] = {}
    for u in units.values():
        by_fund.setdefault(norm(u.fund), []).append(u)
    chained = 0
    for ev in lineage:
        if ev["history_treatment"] not in ("chain", "caveat"):
            continue
        preds = [u for f_, ul in by_fund.items() if norm(ev["predecessor_fund"]) in f_ for u in ul]
        succs = [u for f_, ul in by_fund.items() if norm(ev["successor_fund"]) in f_ for u in ul]
        if not preds or not succs:
            continue
        cutoff = ev["event_date"]
        # simplest defensible rule: chain the predecessor's DEFAULT (first) unit's
        # pre-event returns into every successor unit lacking those quarters
        pred = max(preds, key=lambda u: len(u.returns))
        for su in succs:
            if not su.fees and not su.returns:
                continue  # consumed husk from reconcile — nothing real to chain into
            for q, r in pred.returns.items():
                if q < cutoff and q not in su.returns:
                    su.returns[q] = r
                    su.__dict__.setdefault("inherited_from", ev["predecessor_fund"])
                    su.__dict__.setdefault("inherited_before", cutoff)
                    chained += 1
    print(f"[build] lineage: {chained} quarter-returns chained onto successors")

def write_outputs(units: dict[str, Unit], lineage: list[dict]):
    OUT.mkdir(parents=True, exist_ok=True)
    keep = [u for u in units.values() if u.returns and u.fees]
    fee_no_ret = sum(1 for u in units.values() if u.fees and not u.returns)
    ret_no_fee = sum(1 for u in units.values() if u.returns and not u.fees)
    all_quarters = sorted({q for u in keep for q in u.returns})
    print(f"[build] {len(keep)} units complete (returns+fees) | dropped: "
          f"{fee_no_ret} CPPP units without returns (fix via join_report/aliases), "
          f"{ret_no_fee} return-series without current fees (mostly closed products) | "
          f"{len(all_quarters)} quarters spanning {all_quarters[0]}..{all_quarters[-1]}"
          if keep else "[build] NOTHING complete — check mapping")

    # ---- funds.json in exactly the website's shape -------------------------
    funds, series = [], {}
    for i, u in enumerate(sorted(keep, key=lambda x: (x.fund, x.product)), start=1):
        first_q_idx = all_quarters.index(min(u.returns))
        funds.append({
            "id": i,
            "fund": u.fund,
            "product": u.product + (f" {u.lifecycle}" if u.lifecycle else ""),
            "label": u.product,
            "growth": u.growth,
            "fees": u.fees,
            "adminFees": getattr(u, "admin_fees", None),
            "sinceQ": first_q_idx,
            "chained": bool(getattr(u, "inherited_from", None)),
            "mergedFrom": getattr(u, "inherited_from", None),
            "testFails": u.test_fails,
            "grossOfTax": u.gross_of_tax,
        })
        series[str(i)] = [u.returns.get(q) for q in all_quarters]
    (OUT / "funds.json").write_text(json.dumps(
        {"asOf": date.today().isoformat(), "quarters": all_quarters,
         "funds": funds, "series": series}, indent=1))
    print(f"[build] wrote {OUT/'funds.json'}")

    # ---- SQLite ------------------------------------------------------------
    db = sqlite3.connect(OUT / "super.db")
    db.executescript("""
        DROP TABLE IF EXISTS unit; DROP TABLE IF EXISTS quarterly_return;
        DROP TABLE IF EXISTS fee_point; DROP TABLE IF EXISTS lineage;
        CREATE TABLE unit (unit_id INTEGER PRIMARY KEY, fund TEXT, product TEXT,
            lifecycle TEXT, growth_pct REAL, gross_of_tax INTEGER, chained_from TEXT);
        CREATE TABLE quarterly_return (unit_id INT, quarter_end TEXT, net_return_pct REAL,
            PRIMARY KEY (unit_id, quarter_end));
        CREATE TABLE fee_point (unit_id INT, rep_balance INT, total_fees_pct REAL,
            PRIMARY KEY (unit_id, rep_balance));
        CREATE TABLE lineage (predecessor_fund TEXT, successor_fund TEXT,
            event_date TEXT, event_type TEXT, history_treatment TEXT, notes TEXT);
    """)
    bals = [10000, 25000, 50000, 100000, 250000]
    for i, u in enumerate(sorted(keep, key=lambda x: (x.fund, x.product)), start=1):
        db.execute("INSERT INTO unit VALUES (?,?,?,?,?,?,?)",
                   (i, u.fund, u.product, u.lifecycle, u.growth,
                    int(u.gross_of_tax), getattr(u, "inherited_from", None)))
        db.executemany("INSERT INTO quarterly_return VALUES (?,?,?)",
                       [(i, q, r) for q, r in sorted(u.returns.items())])
        db.executemany("INSERT INTO fee_point VALUES (?,?,?)",
                       [(i, b, f_) for b, f_ in zip(bals, u.fees) if f_ is not None])
    db.executemany("INSERT INTO lineage VALUES (?,?,?,?,?,?)",
                   [(e["predecessor_fund"], e["successor_fund"], e["event_date"],
                     e["event_type"], e["history_treatment"], e.get("notes", "")) for e in lineage])
    db.commit()
    print(f"[build] wrote {OUT/'super.db'}")

def probe():
    """Diagnose period coverage and column choices across every source file."""
    csv_path = RAW / "qsps_history.csv"
    if csv_path.exists():
        print("=" * 78)
        print(csv_path.name)
        df = pd.read_csv(csv_path, low_memory=False)
        print(f"  rows={len(df)}  columns={len(df.columns)}")
        print("  all columns:", ", ".join(repr(c) for c in df.columns))
        for c in df.columns:
            if "return" in canon(c):
                vals = [clean_num(v) for v in df[c]]
                nn = sum(1 for v in vals if v is not None)
                sample = [v for v in vals if v is not None][:5]
                print(f"  return-ish column {c!r}: {nn}/{len(df)} non-null, sample {sample}")
        # low-cardinality columns reveal long-format dimensions (duration,
        # measurement basis, gross/net) that would need row filtering
        for c in df.columns:
            if df[c].dtype == object:
                u = df[c].dropna().unique()
                if 0 < len(u) <= 12:
                    print(f"  dimension column {c!r}: {list(u)[:12]}")
        # period range
        for c in df.columns:
            if canon(c) in ("period", "quarter", "date", "reportingperiod"):
                ps = [parse_quarter(v) for v in df[c]]
                ps = [p for p in ps if p]
                if ps:
                    print(f"  period column {c!r}: {min(ps)} .. {max(ps)}")
                break
    for filekey in ("qsps_current", "qmys_backseries", "qmys_current"):
        path = RAW / f"{filekey}.xlsx"
        if not path.exists():
            print(f"[probe] {path.name} missing")
            continue
        print("=" * 78)
        print(path.name)
        xl = pd.ExcelFile(path)
        for sheet in [s for s in xl.sheet_names if re.search(r"table", s, re.I)]:
            try:
                df = read_sheet_with_header(path, sheet, MAPPING["qmys"]["fund"] + MAPPING["qmys"]["product"])
            except Exception:
                continue
            base = {k: v for k, v in MAPPING["qmys"].items() if k != "return_pct"}
            m = resolve_columns(df, base, f"{path.name}/{sheet}", strict=False)
            if m is None:
                continue
            sel = select_returns_column(df)
            periods = [parse_quarter(v) for v in df[m["period"]]]
            pmin = min((p for p in periods if p), default="?")
            pmax = max((p for p in periods if p), default="?")
            print(f"\n  [{sheet}] rows={len(df)}  period {pmin} .. {pmax}")
            retcols = [c for c in df.columns if "return" in canon(c)]
            print(f"    columns mentioning 'return': {retcols}")
            if sel:
                col, scale = sel
                print(f"    chosen returns column: {col!r} (scale x{scale:g})")
                per_year = {}
                for p, v in zip(periods, (clean_num(x) for x in df[col])):
                    if p:
                        y = p[:4]
                        per_year.setdefault(y, [0, 0])
                        per_year[y][0] += 1
                        if v is not None:
                            per_year[y][1] += 1
                print("    year: rows -> non-null returns")
                for y in sorted(per_year):
                    tot, nn = per_year[y]
                    mark = "  <-- GOING DARK" if nn == 0 and tot > 0 else ""
                    print(f"      {y}: {tot} -> {nn}{mark}")
            else:
                print("    no column validates as returns")
            # ---- raw sample of recent rows: expose WHY values read as null ----
            recent_idx = [i for i, p in enumerate(periods) if p and p >= "2024-01-01"][:3]
            if recent_idx:
                print("    RAW rows dated 2024+ (EVERY non-empty cell — find where returns went):")
                for i in recent_idx:
                    row = df.iloc[i]
                    ident = " / ".join(str(row[m[k]])[:24] for k in ("fund", "product") if k in m)
                    print(f"      {periods[i]}  {ident}")
                    for c in df.columns:
                        v = row[c]
                        try:
                            empty = v is None or pd.isna(v)
                        except (TypeError, ValueError):
                            empty = False
                        if not empty:
                            print(f"        {str(c)[:58]!r:62} = {str(v)[:40]!r}")

def verify():
    """Spot-check the seam: print 2024 quarters (sourced from the QSPS
    comparison-basis CSV) and compounded periods for flagship funds, for
    comparison against the funds' published figures."""
    fpath = OUT / "funds.json"
    if not fpath.exists():
        sys.exit("run `python ingest.py build` first")
    d = json.loads(fpath.read_text())
    qs = d["quarters"]
    targets = ["australiansuper", "hostplus", "australian retirement", "aware", "hesta"]
    def compound(vals):
        out = 1.0
        for v in vals:
            if v is None:
                return None
            out *= 1 + v / 100
        return (out - 1) * 100
    shown = 0
    for f in d["funds"]:
        if not any(t in canon(f["fund"]) or t in canon(f["product"]) for t in map(canon, targets)):
            continue
        s = d["series"][str(f["id"])]
        y2024 = [(q, s[i]) for i, q in enumerate(qs) if q.startswith("2024")]
        cy24 = compound([v for _, v in y2024])
        fy24 = compound([s[qs.index(q)] for q in
                         ("2023-09-30", "2023-12-31", "2024-03-31", "2024-06-30")
                         if q in qs])
        cy25 = compound([s[qs.index(q)] for q in qs if q.startswith("2025")])
        stage = f" [{f['lifecycle']}]" if f.get("lifecycle") else ""
        g = f.get("growth")
        print(f"\n{f['fund']} — {f['product']}{stage}  |  growth assets: "
              f"{g:.0f}%" if g is not None else f"\n{f['fund']} — {f['product']}{stage}")
        print("  2024 quarters: " + "  ".join(f"{q[5:7]}: {v:+.2f}%" if v is not None else f"{q[5:7]}: n/a" for q, v in y2024))
        for label, val in (("CY2024", cy24), ("FY2023-24", fy24), ("CY2025", cy25)):
            print(f"  {label} compound: {val:+.2f}%" if val is not None else f"  {label} compound: n/a")
        shown += 1
    if not shown:
        print("no flagship funds matched; fund names available:", len(d["funds"]))


def gaps():
    """Audit internal gaps: which quarters are missing for how many units, and
    how the QSPS history CSV names the lifecycle stages it holds for the same
    funds — the side-by-side needed to fix stage matching."""
    fpath = OUT / "funds.json"
    if not fpath.exists():
        sys.exit("run `python ingest.py build` first")
    d = json.loads(fpath.read_text())
    qs = d["quarters"]; n = len(d["funds"])
    missing_per_q = {q: 0 for q in qs}
    gapped = []
    for f in d["funds"]:
        s = d["series"][str(f["id"])]
        first = next((i for i, v in enumerate(s) if v is not None), None)
        holes = [qs[i] for i in range(first, len(s)) if s[i] is None] if first is not None else []
        for h in holes:
            missing_per_q[h] += 1
        if holes:
            gapped.append((f, holes))
    print(f"[gaps] {len(gapped)} of {n} units have INTERNAL gaps (missing quarters after their history began)")
    print("[gaps] quarters missing for >5% of units:")
    for q in qs:
        if missing_per_q[q] > 0.05 * n:
            print(f"   {q}: {missing_per_q[q]} units missing")
    print("\n[gaps] 3 example gapped units:")
    for f, holes in gapped[:3]:
        print(f"   {f['fund']} | {f['product']} | stage={f.get('lifecycle') or '-'}")
        print(f"      missing: {holes[0]} .. {holes[-1]} ({len(holes)}q)")
    # how does the history CSV name stages for these funds?
    path = RAW / "qsps_history.csv"
    if path.exists() and gapped:
        df = pd.read_csv(path, low_memory=False)
        cols = {canon(c): c for c in df.columns}
        fn = cols.get("fundname"); pn = cols.get("productname")
        lc = cols.get("lifecyclename"); on = cols.get("investmentoptionname")
        print("\n[gaps] QSPS history CSV rows for the first gapped fund (distinct name combos, up to 12):")
        f0 = gapped[0][0]
        want = canon(f0["fund"])
        sub = df[df[fn].astype(str).map(lambda x: canon(x) in want or want in canon(x))]
        seen = set()
        for _, r in sub.iterrows():
            combo = (str(r[fn]), str(r[pn]), str(r[lc]) if lc else "", str(r[on]) if on else "")
            if combo in seen: continue
            seen.add(combo)
            print(f"   fund={combo[0]!r} product={combo[1]!r} life_cycle={combo[2]!r} option={combo[3]!r}")
            if len(seen) >= 12: break
        if not seen:
            print(f"   (no rows in the filtered CSV for fund {f0['fund']!r})")

def build():
    units: dict[str, Unit] = {}
    load_cppp(units)
    # QSPS loads FIRST: later loads overwrite overlapping quarters, so the
    # long-established qmys rep-member metric wins for <=Sep-2023 and QSPS
    # supplies only what qmys lacks — the quarters after APRA discontinued
    # per-quarter returns in the MySuper workbook (Dec-2023 onward).
    load_qsps_history(units)                   # QSPS backfile CSV (oldest trust)
    load_quarterly(units, "qsps_current")      # QSPS workbook: trailing quarters
    load_quarterly(units, "qmys_backseries")   # Sep 2013 - Jun 2020
    load_quarterly(units, "qmys_current")      # Sep 2020 - Sep 2023 (returns)
    reconcile(units)                           # fuzzy-join CPPP <-> quarterly names
    lineage = load_lineage()
    apply_lineage(units, lineage)
    write_outputs(units, lineage)

# =============================================================================
if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "all"
    {"fetch": fetch, "inspect": inspect, "build": build, "probe": probe, "verify": verify, "gaps": gaps,
     "all": lambda: (fetch(), build())}.get(cmd, lambda: sys.exit(
        "usage: python ingest.py [fetch|inspect|build|probe|verify|gaps|all]"))()
