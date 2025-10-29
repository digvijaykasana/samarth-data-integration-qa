
import os, re, time
from typing import Any, Dict, Iterator, List, Optional, Tuple
import requests
import pandas as pd
import duckdb

API_KEY = "579b464db66ec23bdd000001d7881bc45d574d94453b5629ab6bb386"
CROP_RESOURCE_ID = "35be999b-0208-4354-b557-f6ca9a5355de"
RAINFALL_RESOURCE_ID = "8e0bd482-4aba-4d99-9cb9-ff124f6f1c2f"
DUCKDB_PATH = "samarth_data.duckdb"
SUBDIV_TOKEN_CSV = "subdivision_token_to_state.csv"

STATE_TO_REGION = {"Jammu and Kashmir": "Northern Mountains", "Himachal Pradesh": "Northern Mountains", "Uttarakhand": "Northern Mountains", "Sikkim": "Northern Mountains", "Assam": "Northern Mountains", "Meghalaya": "Northern Mountains", "Nagaland": "Northern Mountains", "Manipur": "Northern Mountains", "Mizoram": "Northern Mountains", "Tripura": "Northern Mountains", "Arunachal Pradesh": "Northern Mountains", "Punjab": "Northern Plains", "Haryana": "Northern Plains", "Delhi": "Northern Plains", "Uttar Pradesh": "Northern Plains", "Bihar": "Northern Plains", "West Bengal": "Northern Plains", "Madhya Pradesh": "Peninsular Plateau", "Chhattisgarh": "Peninsular Plateau", "Jharkhand": "Peninsular Plateau", "Maharashtra": "Peninsular Plateau", "Telangana": "Peninsular Plateau", "Karnataka": "Peninsular Plateau", "Andhra Pradesh": "Peninsular Plateau", "Odisha": "Peninsular Plateau", "Goa": "Coastal Plains", "Kerala": "Coastal Plains", "Tamil Nadu": "Coastal Plains", "Puducherry": "Coastal Plains", "Andaman and Nicobar Islands": "Islands", "Lakshadweep": "Islands", "Gujarat": "Indian Desert", "Rajasthan": "Indian Desert", "Dadra and Nagar Haveli": "Indian Desert", "Chandigarh": "Northern Plains"}
CROP_TO_TYPE    = {"rice": "Cereals", "wheat": "Cereals", "maize": "Cereals", "barley": "Cereals", "bajra": "Cereals", "jowar": "Cereals", "ragi": "Cereals", "small millets": "Cereals", "other cereals & millets": "Cereals", "gram": "Pulses", "arhar/tur": "Pulses", "moong(green gram)": "Pulses", "urad": "Pulses", "masoor": "Pulses", "peas & beans (pulses)": "Pulses", "other rabi pulses": "Pulses", "other kharif pulses": "Pulses", "rajmash kholar": "Pulses", "khesari": "Pulses", "groundnut": "Oilseeds", "sesamum": "Oilseeds", "castor seed": "Oilseeds", "sunflower": "Oilseeds", "linseed": "Oilseeds", "safflower": "Oilseeds", "niger seed": "Oilseeds", "soyabean": "Oilseeds", "rapeseed &mustard": "Oilseeds", "other oilseeds": "Oilseeds", "sugarcane": "Commercial", "tobacco": "Commercial", "cotton(lint)": "Commercial", "kapas": "Commercial", "tea": "Commercial", "coffee": "Commercial", "rubber": "Commercial", "other fibres": "Commercial", "dry chillies": "Spices", "turmeric": "Spices", "coriander": "Spices", "ginger": "Spices", "dry ginger": "Spices", "garlic": "Spices", "cardamom": "Spices", "cond-spcs other": "Spices", "perilla": "Spices", "potato": "Vegetables", "onion": "Vegetables", "tomato": "Vegetables", "brinjal": "Vegetables", "cabbage": "Vegetables", "cauliflower": "Vegetables", "bhindi": "Vegetables", "cucumber": "Vegetables", "pump kin": "Vegetables", "bottle gourd": "Vegetables", "bitter gourd": "Vegetables", "drum stick": "Vegetables", "beans & mutter(vegetable)": "Vegetables", "other vegetables": "Vegetables", "colocosia": "Vegetables", "peas (vegetable)": "Vegetables", "ribed guard": "Vegetables", "snak guard": "Vegetables", "ash gourd": "Vegetables", "bean": "Vegetables", "carrot": "Vegetables", "redish": "Vegetables", "banana": "Fruits", "mango": "Fruits", "orange": "Fruits", "grapes": "Fruits", "pome fruit": "Fruits", "pome granet": "Fruits", "lemon": "Fruits", "litchi": "Fruits", "papaya": "Fruits", "pineapple": "Fruits", "sapota": "Fruits", "other fresh fruits": "Fruits", "citrus fruit": "Fruits", "other citrus fruit": "Fruits", "ber": "Fruits", "jack fruit": "Fruits", "peach": "Fruits", "pear": "Fruits", "plums": "Fruits", "apple": "Fruits", "coconut": "Plantation", "arecanut": "Plantation", "arcanut (processed)": "Plantation", "atcanut (raw)": "Plantation", "cashewnut": "Plantation", "cashewnut processed": "Plantation", "cashewnut raw": "Plantation", "black pepper": "Plantation", "sweet potato": "Roots & Tubers", "yam": "Roots & Tubers", "tapioca": "Roots & Tubers", "beet root": "Roots & Tubers", "jute": "Fibres", "mesta": "Fibres", "jute & mesta": "Fibres", "total foodgrain": "Other", "other dry fruit": "Other", "sannhamp": "Other"}
def _session_with_retries(total=5, backoff=0.5):
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry
    s = requests.Session()
    retry = Retry(
        total=total,
        connect=total,
        read=total,
        backoff_factor=backoff,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET"])
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.mount("http://",  HTTPAdapter(max_retries=retry))
    return s
# -------------------- API helpers --------------------
def _iter_batches(resource_id: str, api_key: str, page_size: int = 10000) -> Iterator[List[Dict[str, Any]]]:
    base = f"https://api.data.gov.in/resource/{resource_id}"
    session = requests.Session()
    offset = 0
    while True:
        r = session.get(base, params={"api-key": api_key, "format":"json", "limit": page_size, "offset": offset}, timeout=60)
        r.raise_for_status()
        payload = r.json()
        recs = payload.get("records", [])
        if not recs:
            return
        yield recs
        offset += page_size
        time.sleep(0.15)
        if len(recs) < page_size:
            return


def _iter_batches_from_offset(resource_id: str, api_key: str, start_offset: int, page_size: int = 10000) -> Iterator[Tuple[int, List[Dict[str, Any]]]]:
    base = f"https://api.data.gov.in/resource/{resource_id}"
    s = _session_with_retries(total=4, backoff=0.6)
    offset = int(start_offset)
    while True:
        try:
            r = s.get(base, params={"api-key": api_key, "format":"json", "limit": page_size, "offset": offset},
                      timeout=(5, 20))  # (connect, read)
            r.raise_for_status()
            payload = r.json()
            recs = payload.get("records", [])
        except Exception:
            # give up this page silently (don’t block the app)
            break
        if not recs:
            return
        yield offset, recs
        offset += page_size
        time.sleep(0.1)
        if len(recs) < page_size:
            return


# replace _total
def _total(resource_id: str, api_key: str) -> int:
    base = f"https://api.data.gov.in/resource/{resource_id}"
    s = _session_with_retries(total=3, backoff=0.5)
    try:
        r = s.get(base, params={"api-key": api_key, "format":"json", "limit": 1, "offset": 0},
                  timeout=(5, 10))
        r.raise_for_status()
        return int(r.json().get("total", 0))
    except Exception:
        # On timeout/error, report -1 so caller can skip updates
        return -1


# -------------------- Normalizers --------------------
def _canon(s: Any) -> Optional[str]:
    if s is None or (isinstance(s, float) and pd.isna(s)): return None
    return re.sub(r"\s+", " ", str(s).strip())

def _title_state(s: Any) -> Optional[str]:
    t = _canon(s)
    if t is None: return None
    t = t.title()
    t = t.replace("Andaman And Nicobar Islands", "Andaman and Nicobar Islands")
    t = t.replace("Dadra And Nagar Haveli", "Dadra and Nagar Haveli")
    t = t.replace("Jammu And Kashmir", "Jammu and Kashmir")
    return t

def _state_to_region(state: Optional[str]) -> Optional[str]:
    if not state: return None
    return STATE_TO_REGION.get(state, None)

def _crop_to_type(c: Any) -> Optional[str]:
    if c is None or (isinstance(c, float) and pd.isna(c)): return None
    return CROP_TO_TYPE.get(str(c).strip().lower(), "Other")

# -------------------- Metadata (states, tokens) --------------------
def _known_states_from_crops() -> List[str]:
    from collections import Counter
    ctr = Counter()
    for batch in _iter_batches(CROP_RESOURCE_ID, API_KEY, page_size=10000):
        df = pd.DataFrame.from_records(batch)
        df.columns = df.columns.str.strip().str.lower()
        if "state_name" in df.columns:
            ctr.update(df["state_name"].fillna("<NA>").astype(str))
    states = sorted(set(_title_state(s) for s,_ in ctr.items()))
    if "Delhi" not in states:
        states.append("Delhi")
    return states

def _extract_tokens(name: str) -> List[str]:
    t = re.sub(r"[/(),]", " ", name)
    t = t.replace("&", " & ")
    return [p.strip() for p in re.split(r"\s+", t) if p.strip()]

def _load_token_map(tokens: List[str]) -> Dict[str,str]:
    # Create CSV if missing with blank rows so user can edit mappings
    if not os.path.exists(SUBDIV_TOKEN_CSV):
        rows = [{"token": t, "state": ""} for t in sorted(set(tokens))]
        pd.DataFrame(rows).to_csv(SUBDIV_TOKEN_CSV, index=False)
    df = pd.read_csv(SUBDIV_TOKEN_CSV)
    df["token"] = df["token"].astype(str)
    df["state"] = df["state"].apply(lambda x: _title_state(x) if pd.notna(x) and str(x).strip() else "")
    return {row["token"]: row["state"] for _, row in df.iterrows() if str(row["token"]).strip()}

def _subdivision_to_states(subdivision: str, known_states: List[str], token_map: Dict[str,str]) -> List[str]:
    s_title = subdivision.strip().title()
    matched = set()
    for st in known_states:
        if st in s_title:
            matched.add(st)
    if not matched:
        for tok in _extract_tokens(s_title):
            cand = token_map.get(tok, "")
            if cand:
                matched.add(cand)
    return sorted(_title_state(x) for x in matched if x)

# -------------------- Core transforms --------------------
def _normalize_rainfall(df_raw: pd.DataFrame, known_states: List[str], token_map: Dict[str,str]) -> pd.DataFrame:
    df = df_raw.copy()
    df.columns = df.columns.str.strip().str.upper()
    annual_col = "ANNUAL" if "ANNUAL" in df.columns else "ANNUAL_RAINFALL"
    df["YEAR"] = pd.to_numeric(df["YEAR"], errors="coerce")
    df[annual_col] = pd.to_numeric(df[annual_col], errors="coerce")
    df = df.dropna(subset=["SUBDIVISION","YEAR", annual_col])

    rows = []
    for _, r in df.iterrows():
        subs = str(r["SUBDIVISION"])
        yr   = int(r["YEAR"])
        val  = float(r[annual_col])
        states = _subdivision_to_states(subs, known_states, token_map)
        if states:
            for st in states:
                rows.append({"State": st, "YEAR": yr, "ANNUAL": val})
        else:
            st = _title_state(subs)
            if st in known_states:
                rows.append({"State": st, "YEAR": yr, "ANNUAL": val})
    out = pd.DataFrame(rows)
    if out.empty:
        return out
    out = out.groupby(["State","YEAR"])["ANNUAL"].mean().reset_index()
    out["Region"] = out["State"].apply(_state_to_region)
    out = out[["State","Region","YEAR","ANNUAL"]].sort_values(["State","YEAR"]).reset_index(drop=True)
    return out

def _detect_crop_columns(crops_raw: pd.DataFrame) -> Dict[str,str]:
    cols = list(crops_raw.columns)
    def _pick(cols, cands, required=True, label=""):
        s = set(cols)
        for c in cands:
            if c in s: return c
        for c in cands:
            for col in cols:
                if c in col: return col
        if required: raise KeyError(f"Missing column for {label or cands[0]} in {cols}")
        return None
    return {
        "state":    _pick(cols, ["state_name","state"], True, "state"),
        "district": _pick(cols, ["district_name","district"], False, "district"),
        "year":     _pick(cols, ["crop_year","year"], True, "year"),
        "season":   _pick(cols, ["season"], False, "season"),
        "crop":     _pick(cols, ["crop"], True, "crop"),
        "area":     _pick(cols, ["area","area_ha","area_hectare","area_(hectare)","area_in_hectare","area_ha_(hectare)"], False, "area"),
        "prod":     _pick(cols, ["production","production_tonnes","production_(tonnes)","prod_tonnes","prod_(tonnes)","production_in_tonnes"], False, "production"),
    }

def _normalize_crops(df_raw: pd.DataFrame) -> pd.DataFrame:
    df = df_raw.copy()
    df.columns = df.columns.str.strip().str.lower()
    m = _detect_crop_columns(df)
    rename_map = {
        m["state"]: "State",
        m["year"]:  "YEAR",
        m["crop"]:  "Crop",
    }
    if m["district"]: rename_map[m["district"]] = "District"
    if m["season"]:   rename_map[m["season"]]   = "Season"
    if m["area"]:     rename_map[m["area"]]     = "Area"
    if m["prod"]:     rename_map[m["prod"]]     = "Production"

    df = df.rename(columns=rename_map)

    df["State"] = df["State"].apply(_title_state)
    df["Region"] = df["State"].apply(_state_to_region)
    df["YEAR"] = pd.to_numeric(df["YEAR"], errors="coerce").astype("Int64")
    if "Area" in df.columns:
        df["Area"] = pd.to_numeric(df["Area"], errors="coerce")
    if "Production" in df.columns:
        df["Production"] = pd.to_numeric(df["Production"], errors="coerce")
    if "Crop" in df.columns:
        df["crop_type"] = df["Crop"].apply(_crop_to_type)
    else:
        df["crop_type"] = pd.NA
    return df

# -------------------- Full ETL (rarely used; keep for one-shot build) --------------------
def run_full_etl(write_duckdb: bool = True) -> None:
    # Rainfall raw + tokens
    rain_batches = []
    token_source = set()
    for batch in _iter_batches(RAINFALL_RESOURCE_ID, API_KEY, page_size=10000):
        df = pd.DataFrame.from_records(batch)
        df.columns = df.columns.str.strip().str.upper()
        rain_batches.append(df)
        if "SUBDIVISION" in df.columns:
            for s in df["SUBDIVISION"].dropna().astype(str).tolist():
                for tok in _extract_tokens(s):
                    token_source.add(tok)
    rain_raw = pd.concat(rain_batches, ignore_index=True)
    known_states = _known_states_from_crops()
    token_map = _load_token_map(list(token_source))
    rain_state = _normalize_rainfall(rain_raw, known_states, token_map)

    # Crops full
    crop_batches = []
    for batch in _iter_batches(CROP_RESOURCE_ID, API_KEY, page_size=10000):
        crop_batches.append(pd.DataFrame.from_records(batch))
    crops_raw = pd.concat(crop_batches, ignore_index=True)
    crops_norm = _normalize_crops(crops_raw)

    if write_duckdb:
        _write_duckdb(rain_state, crops_norm)

# -------------------- Incremental ETL (fast; only download new pages) --------------------
def run_incremental_etl(prev_totals: Dict[str,int], page_size: int = 10000, hard_cap_pages: Optional[int] = 50) -> Dict[str,int]:
    new = current_totals()
    # if API unreachable, do nothing and return prev
    if new["rainfall_total"] < 0 and new["crops_total"] < 0:
        return prev_totals
    """
    prev_totals comes from current_totals() saved earlier, e.g. {"rainfall_total": 12345, "crops_total": 999999}
    We:
      - check fresh totals
      - for each dataset with growth, fetch ONLY delta pages starting at prev_total
      - append to DuckDB, then recompute region_year tables
    Returns the new totals dict you should store.
    """
    new = current_totals()

    con = duckdb.connect(DUCKDB_PATH)
    # Ensure base tables exist
    con.execute('CREATE TABLE IF NOT EXISTS "rainfall_norm" (State VARCHAR, Region VARCHAR, YEAR INTEGER, ANNUAL DOUBLE)')
    con.execute('CREATE TABLE IF NOT EXISTS "crops_norm"    (State VARCHAR, Region VARCHAR, YEAR INTEGER, Crop VARCHAR, Season VARCHAR, District VARCHAR, Area DOUBLE, Production DOUBLE, crop_type VARCHAR)')

    # --- RAINFALL delta (usually small) ---
    if new["rainfall_total"] > prev_totals.get("rainfall_total", 0):
        start_offset = prev_totals.get("rainfall_total", 0)
        # First we need tokens and states: collect tokens from ALL subs, but to keep it light we can
        # sample token set from existing DB + delta pages. If DB empty, we do a quick one-shot of 1 page to seed tokens.
        # Safer: rebuild tokens from the WHOLE rainfall resource only if needed:
        # However rainfall dataset size is modest; we will just build tokens from delta pages and fallback.
        known_states = _known_states_from_crops()

        # Load existing tokens if CSV exists
        token_map = _load_token_map([])
        token_keys = set(token_map.keys())

        # Gather delta raw
        rain_delta_batches = []
        pages = 0
        for offset, recs in _iter_batches_from_offset(RAINFALL_RESOURCE_ID, API_KEY, start_offset, page_size=page_size):
            rain_delta_batches.append(pd.DataFrame.from_records(recs))
            # keep tokens
            df_tmp = pd.DataFrame.from_records(recs)
            if "SUBDIVISION" in df_tmp.columns:
                for s in df_tmp["SUBDIVISION"].dropna().astype(str).tolist():
                    for tok in _extract_tokens(s):
                        token_keys.add(tok)
            pages += 1
            if hard_cap_pages and pages >= hard_cap_pages:
                break

        # refresh token map with any new tokens added
        token_map = _load_token_map(sorted(token_keys))

        if rain_delta_batches:
            rain_delta_raw = pd.concat(rain_delta_batches, ignore_index=True)
            rain_delta_norm = _normalize_rainfall(rain_delta_raw, known_states, token_map)

            # append into rainfall_norm
            con.register("rain_delta_norm", rain_delta_norm)
            con.execute('INSERT INTO "rainfall_norm" SELECT * FROM "rain_delta_norm"')

    # --- CROPS delta (large; only fetch deltas) ---
    if new["crops_total"] > prev_totals.get("crops_total", 0):
        start_offset = prev_totals.get("crops_total", 0)

        crop_delta_batches = []
        pages = 0
        for offset, recs in _iter_batches_from_offset(CROP_RESOURCE_ID, API_KEY, start_offset, page_size=page_size):
            crop_delta_batches.append(pd.DataFrame.from_records(recs))
            pages += 1
            if hard_cap_pages and pages >= hard_cap_pages:
                break

        if crop_delta_batches:
            crops_delta_raw = pd.concat(crop_delta_batches, ignore_index=True)
            crops_delta_norm = _normalize_crops(crops_delta_raw)

            # align schema to crops_norm table
            required_cols = ["State","Region","YEAR","Crop","Season","District","Area","Production","crop_type"]
            for c in required_cols:
                if c not in crops_delta_norm.columns:
                    crops_delta_norm[c] = pd.NA
            crops_delta_norm = crops_delta_norm[required_cols]

            con.register("crops_delta_norm", crops_delta_norm)
            con.execute('INSERT INTO "crops_norm" SELECT * FROM "crops_delta_norm"')

    # --- Recompute aggregates from base tables (DuckDB is fast)
    con.execute("""
        CREATE OR REPLACE TABLE "region_year_rainfall" AS
        SELECT "Region","YEAR", AVG("ANNUAL") AS mean_annual_rainfall_mm
        FROM "rainfall_norm"
        WHERE "Region" IS NOT NULL AND "YEAR" IS NOT NULL
        GROUP BY "Region","YEAR"
    """)
    con.execute("""
        CREATE OR REPLACE TABLE "region_year_crops" AS
        SELECT "Region","YEAR","crop_type",
               SUM(COALESCE("Production",0)) AS total_production_tonnes,
               SUM(COALESCE("Area",0))       AS total_area_hectares
        FROM "crops_norm"
        WHERE "Region" IS NOT NULL AND "YEAR" IS NOT NULL AND "crop_type" IS NOT NULL
        GROUP BY "Region","YEAR","crop_type"
    """)
    con.execute("""
        CREATE OR REPLACE TABLE "merged_region_year" AS
        SELECT c."Region", c."YEAR", c."crop_type",
               c.total_production_tonnes, c.total_area_hectares,
               r.mean_annual_rainfall_mm
        FROM "region_year_crops" c
        INNER JOIN "region_year_rainfall" r
          ON c."Region" = r."Region" AND c."YEAR" = r."YEAR"
    """)
    con.close()
    return new

# -------------------- Utility --------------------

def current_totals() -> Dict[str, int]:
    return {
        "rainfall_total": _total(RAINFALL_RESOURCE_ID, API_KEY),
        "crops_total": _total(CROP_RESOURCE_ID, API_KEY)
    }

