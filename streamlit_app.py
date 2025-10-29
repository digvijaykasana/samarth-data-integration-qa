# streamlit_app.py
# Hybrid real-time Q&A over data.gov.in (crops + rainfall) using DuckDB + incremental ETL

import json, re, time, shutil, os
from typing import List, Dict, Any, Optional, Tuple

import streamlit as st
import duckdb
import pandas as pd

# Import ETL (normalizes + writes DuckDB on delta)
import importlib
etl = importlib.import_module("samarth_etl")


DUCKDB_PATH = "samarth_data.duckdb"
CROPS_SOURCE_URL = "https://www.data.gov.in/resource/district-wise-season-wise-crop-production-statistics-1997"
RAINFALL_SOURCE_URL = "https://www.data.gov.in/resource/sub-divisional-monthly-rainfall-1901-2017"

# DB helpers 
def connect_db():
    """
    Open the main DuckDB. If locked by another process after several retries,
    open a temporary copy so the app still works read-only.
    """
    attempts, last_err = 0, None
    while attempts < 10:
        try:
            con = duckdb.connect(DUCKDB_PATH, config={"threads": "4"})
            # Ensure base/aggregate tables exist
            con.execute("""CREATE TABLE IF NOT EXISTS meta_api_totals (key TEXT PRIMARY KEY, value TEXT)""")
            con.execute('CREATE TABLE IF NOT EXISTS "rainfall_norm" (State VARCHAR, Region VARCHAR, YEAR INTEGER, ANNUAL DOUBLE)')
            con.execute('CREATE TABLE IF NOT EXISTS "crops_norm" (State VARCHAR, Region VARCHAR, YEAR INTEGER, Crop VARCHAR, Season VARCHAR, District VARCHAR, Area DOUBLE, Production DOUBLE, crop_type VARCHAR)')
            con.execute('CREATE TABLE IF NOT EXISTS "region_year_rainfall" (Region VARCHAR, YEAR INTEGER, mean_annual_rainfall_mm DOUBLE)')
            con.execute('CREATE TABLE IF NOT EXISTS "region_year_crops" (Region VARCHAR, YEAR INTEGER, crop_type VARCHAR, total_production_tonnes DOUBLE, total_area_hectares DOUBLE)')
            con.execute('CREATE TABLE IF NOT EXISTS "merged_region_year" (Region VARCHAR, YEAR INTEGER, crop_type VARCHAR, total_production_tonnes DOUBLE, total_area_hectares DOUBLE, mean_annual_rainfall_mm DOUBLE)')
            return con
        except Exception as e:
            last_err = e
            attempts += 1
            time.sleep(0.5 * attempts)
            if attempts == 5 and os.path.exists(DUCKDB_PATH):
                tmp_path = DUCKDB_PATH.replace(".duckdb", "_copy.duckdb")
                try:
                    shutil.copy(DUCKDB_PATH, tmp_path)
                    con = duckdb.connect(tmp_path, config={"threads": "4"})
                    st.session_state["__db_is_copy__"] = True
                    return con
                except Exception as ee:
                    last_err = ee
    raise last_err

def get_prev_totals(con) -> Optional[Dict[str,int]]:
    rows = con.execute("SELECT value FROM meta_api_totals WHERE key='api_totals'").fetchall()
    return json.loads(rows[0][0]) if rows else None

def set_prev_totals(con, totals: Dict[str,int]):
    con.execute("DELETE FROM meta_api_totals WHERE key='api_totals'")
    con.execute("INSERT INTO meta_api_totals VALUES ('api_totals', ?)", [json.dumps(totals)])

def rebuild_aggregates(con):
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

#  Reference lists (for UI) 
def load_reference_lists(con) -> Tuple[List[str], List[str]]:
    crop_types = [r[0] for r in con.execute('SELECT DISTINCT crop_type FROM "crops_norm" WHERE crop_type IS NOT NULL ORDER BY 1').fetchall()]
    regions = [r[0] for r in con.execute('SELECT DISTINCT "Region" FROM "crops_norm" WHERE "Region" IS NOT NULL ORDER BY 1').fetchall()]
    extra_regions = [r[0] for r in con.execute('SELECT DISTINCT "Region" FROM "rainfall_norm" WHERE "Region" IS NOT NULL EXCEPT SELECT DISTINCT "Region" FROM "crops_norm"').fetchall()]
    regions = sorted(set(regions) | set(extra_regions))
    return crop_types, regions

# Parsing helpers
def parse_last_n_years(text: str) -> Optional[int]:
    m = re.search(r"last\s+(\d+)\s+available\s+years", text, re.I)
    return int(m.group(1)) if m else None

def parse_explicit_years_range(text: str) -> Optional[Tuple[int,int]]:
    m = re.search(r"\b(19|20)\d{2}\s*[-–]\s*(19|20)\d{2}", text)
    if not m:
        return None
    yrs = re.findall(r"(?:19|20)\d{2}", m.group(0))
    return (int(yrs[0]), int(yrs[-1])) if len(yrs) >= 2 else None

def parse_year_list(text: str) -> Optional[List[int]]:
    inside = re.search(r"\(([^)]*?)\)", text)
    if not inside:
        return None
    nums = re.findall(r"(?:19|20)\d{2}", inside.group(1))
    return [int(x) for x in nums] if nums else None

def extract_states_pair(text: str) -> Optional[Tuple[str,str]]:
    # tolerant parser 
    m = re.search(r"rainfall in ([A-Za-z &]+?) and ([A-Za-z &]+?) (?:for|over)", text, re.I)
    if m:
        return m.group(1).strip().title(), m.group(2).strip().title()
    return None

def extract_states_for_q2(text: str) -> Optional[Tuple[str, str, str]]:
    # Examples it should parse:
    # "Identify the district in Maharashtra with the highest production of Sugarcane in the most recent year available
    #  and compare that with the district with the lowest production of Sugarcane in Karnataka."
    pat = re.compile(
        r"district\s+in\s+([A-Za-z][A-Za-z &]+?)\s+with\s+the\s+highest\s+production\s+of\s+([A-Za-z() .&/\-]+?)\s+.*?lowest.*?\s+in\s+([A-Za-z][A-Za-z &]+?)\b",
        flags=re.IGNORECASE | re.DOTALL,
    )
    m = pat.search(text)
    if not m:
        return None
    sx = m.group(1).strip().title()
    crop = m.group(2).strip()
    sy = m.group(3).strip().title()
    return sx, crop, sy


def extract_region_and_type(text: str) -> Optional[Tuple[str,str]]:
    # “Analyze the production trend of Pulses in the Northern Plains …”
    m = re.search(r"production trend of ([A-Za-z ]+?) in (?:the\s+)?([A-Za-z ]+?) (?:over|during|for)", text, re.I)
    if m:
        return m.group(1).strip(), m.group(2).strip()
    return None

def extract_types_and_region(text: str) -> Optional[Tuple[str, str, str, int]]:
    # Capture region up to a stopper phrase (based on/for the last/over the last) or end.
    pat = re.compile(
        r"promote\s+([A-Za-z &]+?)\s+over\s+([A-Za-z &]+?)\s+(?:in|within)\s+(.+?)\s*"
        r"(?:(?:,|\.)?\s*based\s+on\b|(?:,|\.)?\s*for\s+the\s+last\b|(?:,|\.)?\s*over\s+the\s+last\b|$)",
        flags=re.IGNORECASE | re.DOTALL,
    )
    m = pat.search(text)
    if not m:
        return None
    type_a = m.group(1).strip()
    type_b = m.group(2).strip()
    region = m.group(3).strip()

  
    mN = re.search(r"last\s+(\d+)\s+years", text, re.IGNORECASE)
    N = int(mN.group(1)) if mN else 7
    return type_a, type_b, region, N


def extract_M(text: str) -> int:
    m = re.search(r"top\s+(\d+)\s+most\s+produced", text, re.I)
    return int(m.group(1)) if m else 5


#  helper used by Q2 to match crop name variants like "Sugarcane (Autumn)" \
def _sanitize_crop_name(s: str) -> str:
    if not s:
        return ""
    # remove anything in parentheses, then drop all non-alphanumerics, lowercase
    t = re.sub(r"\(.*?\)", "", s)
    t = re.sub(r"[^A-Za-z0-9]+", "", t)
    return t.lower()


# Year-window util
def compute_year_window_for_last_n(con, states: List[str], n: int) -> List[int]:
    rsets = []
    for s in states:
        yrs = [row[0] for row in con.execute('SELECT DISTINCT YEAR FROM "rainfall_norm" WHERE State = ?', [s]).fetchall()]
        rsets.append(set(yrs))
    csets = []
    for s in states:
        yrs = [row[0] for row in con.execute('SELECT DISTINCT YEAR FROM "crops_norm" WHERE State = ?', [s]).fetchall()]
        csets.append(set(yrs))
    inter = set.intersection(*rsets, *csets) if rsets and csets else set()
    years = sorted(inter)
    return years[-n:] if len(years) >= n else years

#  Query engines 
def answer_q1(con, text: str) -> Dict[str, Any]:
    """
    Compare avg annual rainfall in State_X and State_Y for last N available years.
    If the prompt ALSO includes 'top M most produced crops of <Crop_Type_C>', add that section.
    Otherwise return rainfall-only.
    """
    pair = extract_states_pair(text)
    if not pair:
        return {"error": "Could not parse the two states."}
    s1, s2 = pair

    n = parse_last_n_years(text)
    yr_range = parse_explicit_years_range(text)
    yr_list = parse_year_list(text)

    # detect if user asked for top crops part
    crops_part = re.search(r"top\s+\d+\s+most\s+produced\s+crops", text, re.I) is not None
    crop_type = None
    mtype = re.search(r"crops of ([A-Za-z ]+)", text, re.I)
    if crops_part and mtype:
        crop_type = mtype.group(1).strip()

    # year window
    if yr_range:
        years = list(range(yr_range[0], yr_range[1] + 1))
    elif yr_list:
        years = yr_list
    elif n:
        years = compute_year_window_for_last_n(con, [s1, s2], n)
    else:
        years = compute_year_window_for_last_n(con, [s1, s2], 5)
    if not years:
        return {"error": "No overlapping years between rainfall and crops for selected states."}

    years_tuple = tuple(years)

    # rainfall table
    q_rain = f"""
        SELECT State, AVG(ANNUAL) AS Avg_Annual_Rainfall_mm, LIST_SORT(ARRAY_DISTINCT(LIST(YEAR))) AS Years_Covered
        FROM "rainfall_norm"
        WHERE State IN (?, ?) AND YEAR IN {years_tuple}
        GROUP BY State
        ORDER BY State
    """
    rain_df = con.execute(q_rain, [s1, s2]).fetchdf()

    result = {"years": years, "rainfall": rain_df, "citations": [RAINFALL_SOURCE_URL]}

    # crops part requested?
    if not crops_part:
        return result

    M = extract_M(text) or 5
    params = [s1, s2]
    crop_clause = ""
    if crop_type:
        crop_clause = "AND crop_type ILIKE ?"
        params.append(crop_type)

    q_top = f"""
        SELECT State, Crop, SUM(Production) AS Total_Production
        FROM "crops_norm"
        WHERE State IN (?, ?) AND YEAR IN {years_tuple} {crop_clause}
        GROUP BY State, Crop
    """
    df_top = con.execute(q_top, params).fetchdf()
    top_s1 = (df_top[df_top["State"] == s1].sort_values("Total_Production", ascending=False).head(M))
    top_s2 = (df_top[df_top["State"] == s2].sort_values("Total_Production", ascending=False).head(M))

    result.update({"top_crops": {s1: top_s1, s2: top_s2}, "citations": [RAINFALL_SOURCE_URL, CROPS_SOURCE_URL]})
    return result


def answer_q2(con, text: str) -> Dict[str, Any]:
    """
    Identify district in State_X with highest production of Crop_Z (most recent year available)
    vs district in State_Y with lowest production of Crop_Z (same logic).
    Uses sanitized crop-key equality first; falls back to ILIKE contains if needed.
    Also surfaces candidate state/crop matches on failure for quick debugging.
    """
    parsed = extract_states_for_q2(text)
    if not parsed:
        return {"error": "Could not parse states/crop."}
    sx, raw_crop, sy = parsed

    sx = sx.strip()
    sy = sy.strip()

    # normalized crop key (letters+digits, lowercase)
    def _sanitize_crop_name(s: str) -> str:
        if not s:
            return ""
        t = re.sub(r"\(.*?\)", "", s)
        t = re.sub(r"[^A-Za-z0-9]+", "", t)
        return t.lower()

    crop_key = _sanitize_crop_name(raw_crop)
    crop_like = f"%{raw_crop.strip()}%"
    SAN_EXPR = "lower(regexp_replace(Crop, '[^A-Za-z0-9]', ''))"  # DuckDB

    
    def _state_candidates(name: str) -> List[str]:
        return [r[0] for r in con.execute(
            'SELECT DISTINCT TRIM(State) FROM "crops_norm" WHERE TRIM(State) ILIKE ? ORDER BY 1',
            [f"%{name}%"]
        ).fetchall()]

    def _crop_examples(state: str) -> List[str]:
        return [r[0] for r in con.execute(
            f'''SELECT DISTINCT Crop FROM "crops_norm"
                WHERE TRIM(State) ILIKE ? AND ({SAN_EXPR} = ? OR TRIM(Crop) ILIKE ?)
                LIMIT 20''',
            [state, crop_key, crop_like]
        ).fetchall()]

    def recent_year(state: str) -> Optional[int]:
        #  sanitized-equality
        r = con.execute(
            f'''SELECT MAX(YEAR) FROM "crops_norm"
                WHERE TRIM(State) ILIKE ? AND {SAN_EXPR} = ? AND Production IS NOT NULL''',
            [state, crop_key],
        ).fetchone()
        if r and r[0] is not None:
            return r[0]
        # fallback: contains
        r = con.execute(
            '''SELECT MAX(YEAR) FROM "crops_norm"
               WHERE TRIM(State) ILIKE ? AND TRIM(Crop) ILIKE ? AND Production IS NOT NULL''',
            [state, crop_like],
        ).fetchone()
        return r[0] if r and r[0] is not None else None

    yx = recent_year(sx)
    yy = recent_year(sy)

    if not yx or not yy:
        return {
            "error": (
                "No recent year found for one of the states.",
                {
                    "state_x": sx,
                    "state_x_years": con.execute(
                        f'''SELECT MIN(YEAR), MAX(YEAR) FROM "crops_norm"
                            WHERE TRIM(State) ILIKE ? AND ({SAN_EXPR} = ? OR TRIM(Crop) ILIKE ?)''',
                        [sx, crop_key, crop_like]
                    ).fetchone(),
                    "state_x_candidates": _state_candidates(sx),
                    "state_x_crop_examples": _crop_examples(sx),
                    "state_y": sy,
                    "state_y_years": con.execute(
                        f'''SELECT MIN(YEAR), MAX(YEAR) FROM "crops_norm"
                            WHERE TRIM(State) ILIKE ? AND ({SAN_EXPR} = ? OR TRIM(Crop) ILIKE ?)''',
                        [sy, crop_key, crop_like]
                    ).fetchone(),
                    "state_y_candidates": _state_candidates(sy),
                    "state_y_crop_examples": _crop_examples(sy),
                }
            )
        }


    def district_extreme(state: str, year: int, order: str) -> pd.DataFrame:

        df = con.execute(
            f'''
            SELECT District, SUM(Production) AS Production
            FROM "crops_norm"
            WHERE TRIM(State) ILIKE ?
              AND {SAN_EXPR} = ?
              AND YEAR = ?
              AND Production IS NOT NULL
            GROUP BY District
            ORDER BY Production {order} NULLS LAST, District ASC
            LIMIT 1
            ''',
            [state, crop_key, year],
        ).fetchdf()
        if not df.empty:
            return df

        df = con.execute(
            f'''
            SELECT District, SUM(Production) AS Production
            FROM "crops_norm"
            WHERE TRIM(State) ILIKE ?
              AND TRIM(Crop) ILIKE ?
              AND YEAR = ?
              AND Production IS NOT NULL
            GROUP BY District
            ORDER BY Production {order} NULLS LAST, District ASC
            LIMIT 1
            ''',
            [state, crop_like, year],
        ).fetchdf()
        return df

    dx = district_extreme(sx, yx, "DESC")  # highest in X
    dy = district_extreme(sy, yy, "ASC")   # lowest in Y

    return {
        "years": {sx: yx, sy: yy},
        "max_in_x": dx,
        "min_in_y": dy,
        "citations": [CROPS_SOURCE_URL],
    }



def answer_q3(con, text: str) -> Dict[str, Any]:
    """
    Trend + correlation. If the prompt contains 'provide a summary', we include a one-line summary.
    """
    parsed = extract_region_and_type(text)
    if not parsed:
        return {"error": "Could not parse crop type / region."}
    crop_type, region = parsed

    # fuzzy ILIKE for robustness
    df = con.execute("""
        SELECT YEAR, total_production_tonnes, total_area_hectares, mean_annual_rainfall_mm
        FROM "merged_region_year"
        WHERE "Region" ILIKE ? AND "crop_type" ILIKE ?
        ORDER BY YEAR
    """, [f"%{region}%", f"%{crop_type}%"]).fetchdf()

    if df.empty:
        return {"error": "No data found for that region/crop type."}

    years = sorted(df["YEAR"].dropna().unique().tolist())
    window = years[-10:] if len(years) > 10 else years
    dfw = df[df["YEAR"].isin(window)].copy()

    rho = dfw["total_production_tonnes"].corr(dfw["mean_annual_rainfall_mm"]) if len(dfw) >= 2 else None


    want_summary = bool(re.search(r"provide a summary", text, re.I))
    summary = None
    if want_summary and len(dfw) >= 2 and rho is not None:
        prod_trend = "increasing" if dfw["total_production_tonnes"].iloc[-1] > dfw["total_production_tonnes"].iloc[0] else "decreasing"
        rain_trend = "increasing" if dfw["mean_annual_rainfall_mm"].iloc[-1] > dfw["mean_annual_rainfall_mm"].iloc[0] else "decreasing"
        if rho > 0.3:
            relation = "direct (production rises with rainfall)"
        elif rho < -0.3:
            relation = "inverse (production falls as rainfall increases)"
        else:
            relation = "weak/negligible"
        summary = f"{crop_type} in {region}: production {prod_trend}, rainfall {rain_trend}. Correlation {rho:.2f} ⇒ {relation}."

    # Plot (dual-axis)
    fig = None
    try:
        import plotly.graph_objects as go
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=dfw["YEAR"], y=dfw["total_production_tonnes"], name="Production (tonnes)", mode="lines+markers", yaxis="y1"))
        fig.add_trace(go.Scatter(x=dfw["YEAR"], y=dfw["mean_annual_rainfall_mm"], name="Rainfall (mm)", mode="lines+markers", yaxis="y2"))
        fig.update_layout(
            title=f"Production vs Rainfall: {crop_type} — {region}",
            xaxis_title="Year",
            yaxis=dict(title="Production (tonnes)", side="left"),
            yaxis2=dict(title="Rainfall (mm)", overlaying="y", side="right"),
            legend=dict(x=0.02, y=1.05, orientation="h"),
            height=450
        )
    except Exception:
        pass  

    return {
        "table": dfw,
        "correlation": rho,
        "summary": summary,
        "plot": fig,
        "citations": [RAINFALL_SOURCE_URL, CROPS_SOURCE_URL]
    }

def _canon_str(s: Optional[str]) -> Optional[str]:
    if not s: return s
    return re.sub(r"\s+", " ", s.strip())

def _normalize_crop_type_label(user_text: str) -> str:
    # map common singular/plural/alias to canonical labels used in your DB
    t = (_canon_str(user_text) or "").lower()
    aliases = {
        "millet": "Millets", "millets": "Millets",
        "cereal": "Cereals", "cereals": "Cereals",
        "pulse": "Pulses", "pulses": "Pulses",
        "fruit": "Fruits", "fruits": "Fruits",
        "vegetable": "Vegetables", "vegetables": "Vegetables",
        "oilseed": "Oilseeds", "oilseeds": "Oilseeds",
        "fiber": "Fibres", "fibers": "Fibres", "fibre": "Fibres", "fibres": "Fibres",
        "root": "Roots & Tubers", "tuber": "Roots & Tubers",
        "roots & tubers": "Roots & Tubers", "roots and tubers": "Roots & Tubers",
        "spice": "Spices", "spices": "Spices",
        "plantation": "Plantation", "commercial": "Commercial", "other": "Other"
    }
    return aliases.get(t, user_text.strip())

_CROP_TYPE_ALIASES = {
    # cereals and staples
    "rice": "Cereals",
    "paddy": "Cereals",
    "wheat": "Cereals",
    "maize": "Cereals",
    "corn": "Cereals",
    "barley": "Cereals",
    "millet": "Cereals",
    "millets": "Cereals",
    "sorghum": "Cereals",
    "jowar": "Cereals",
    "bajra": "Cereals",
    "ragi": "Cereals",

    # pulses
    "pulses": "Pulses",
    "gram": "Pulses",
    "chickpea": "Pulses",
    "arhar": "Pulses",
    "toor": "Pulses",
    "moong": "Pulses",
    "urad": "Pulses",
    "lentil": "Pulses",

    # oilseeds
    "mustard": "Oilseeds",
    "rapeseed": "Oilseeds",
    "groundnut": "Oilseeds",
    "sesame": "Oilseeds",
    "soybean": "Oilseeds",
    "sunflower": "Oilseeds",

    # vegetables / fruits
    "vegetable": "Vegetables",
    "vegetables": "Vegetables",
    "fruit": "Fruits",
    "fruits": "Fruits",

    # commercial / fibres / plantation / spices
    "sugarcane": "Commercial",
    "cotton": "Fibres",
    "jute": "Fibres",
    "tea": "Plantation",
    "coffee": "Plantation",
    "rubber": "Plantation",
    "spice": "Spices",
    "spices": "Spices",
}

def _to_canonical_type(raw: str) -> str:
    if not raw:
        return raw
    r = raw.strip().lower()
    return _CROP_TYPE_ALIASES.get(r, raw.strip())


def answer_q4(con, text: str) -> Dict[str, Any]:
    """
    Policy: promote Crop_Type_A over Crop_Type_B in Region_Y; last N years; return 3 data-backed arguments.
    Uses ONLY merged_region_year (Region, YEAR, crop_type, total_production_tonnes, total_area_hectares, mean_annual_rainfall_mm).
    """
    parsed = extract_types_and_region(text)
    if not parsed:
        return {"error": "Could not parse crop types / region / years. Use crop_type buckets (e.g., Cereals, Pulses, Vegetables) and a region name."}

    type_a, type_b, region, N = parsed

    
    region_types = [
        r[0] for r in con.execute(
            'SELECT DISTINCT crop_type FROM "merged_region_year" WHERE "Region" ILIKE ?',
            [region]
        ).fetchall()
    ]

    if not region_types:
        return {"error": f"No data found for region '{region}'."}

    # Case-insensitive resolution of type_a/type_b to the canonical values present in region
    def resolve(t: str) -> Optional[str]:
        for ct in region_types:
            if ct.lower() == t.lower():
                return ct
        return None

    res_a = resolve(type_a)
    res_b = resolve(type_b)

    if not res_a or not res_b:
        avail = ", ".join(region_types) if region_types else "—"
        return {"error": f"No data found for that region/crop types. Available crop_type values in region match: {avail}"}

    # Pull last N years for both types
    df = con.execute("""
        SELECT YEAR, crop_type, total_production_tonnes, total_area_hectares, mean_annual_rainfall_mm
        FROM "merged_region_year"
        WHERE "Region" ILIKE ?
          AND crop_type IN (?, ?)
        ORDER BY YEAR
    """, [region, res_a, res_b]).fetchdf()

    if df.empty:
        return {"error": "No rows in merged_region_year for this region and crop types."}

    years = sorted(df["YEAR"].dropna().unique().tolist())
    window = years[-N:] if len(years) >= N else years
    if not window:
        return {"error": "No years available for the requested window."}

    dfw = df[df["YEAR"].isin(window)].copy()

    def summarize(crop_type_name: str):
        d = dfw[dfw["crop_type"] == crop_type_name].sort_values("YEAR")
        if d.empty:
            return None
        first, last = d.iloc[0], d.iloc[-1]
        prod_delta = (last["total_production_tonnes"] - first["total_production_tonnes"])
        area_delta = (last["total_area_hectares"] - first["total_area_hectares"])
        prod_trend = "increasing" if prod_delta > 0 else ("decreasing" if prod_delta < 0 else "stable")
        area_trend = "increasing" if area_delta > 0 else ("decreasing" if area_delta < 0 else "stable")
        rho = d["total_production_tonnes"].corr(d["mean_annual_rainfall_mm"]) if len(d) >= 2 else None
        return {"df": d, "prod_trend": prod_trend, "area_trend": area_trend, "rho": rho}

    A = summarize(res_a)
    B = summarize(res_b)

    if not A or not B:
        return {"error": "Insufficient data after filtering to the requested window."}

    #  three arguments
    arguments: List[str] = []

    # 1) Production trend comparison
    if A["prod_trend"] != B["prod_trend"]:
        if A["prod_trend"] == "increasing":
            arguments.append(f"Production trend: {res_a} is {A['prod_trend']} while {res_b} is {B['prod_trend']} over the last {len(window)} years.")
        else:
            arguments.append(f"Production trend: {res_a} is {A['prod_trend']} while {res_b} is {B['prod_trend']} over the last {len(window)} years.")
    else:
        arguments.append(f"Both {res_a} and {res_b} show {A['prod_trend']} production over the last {len(window)} years—policy should also weigh area and rainfall resilience.")

    # 2) Land use (area) trend
    if A["area_trend"] == "increasing" and B["area_trend"] != "increasing":
        arguments.append(f"Area under cultivation: {res_a} is {A['area_trend']} vs {res_b} {B['area_trend']}, indicating growing farmer allocation to {res_a}.")
    elif A["area_trend"] == "decreasing" and B["area_trend"] != "decreasing":
        arguments.append(f"Area under cultivation: {res_a} is {A['area_trend']} while {res_b} is {B['area_trend']}. If promoting {res_a}, policy must address its shrinking footprint.")
    else:
        arguments.append(f"Area trends are similar ({res_a}: {A['area_trend']}, {res_b}: {B['area_trend']}).")

    # 3) Rainfall sensitivity (smaller |ρ| ⇒ more resilient)
    if A["rho"] is not None and B["rho"] is not None:
        if abs(A["rho"]) < abs(B["rho"]):
            arguments.append(f"Rainfall sensitivity: |ρ|({res_a})={abs(A['rho']):.2f} < |ρ|({res_b})={abs(B['rho']):.2f} → {res_a} appears more resilient to rainfall swings.")
        elif abs(A["rho"]) > abs(B["rho"]):
            arguments.append(f"Rainfall sensitivity: |ρ|({res_a})={abs(A['rho']):.2f} > |ρ|({res_b})={abs(B['rho']):.2f} → {res_b} appears more resilient.")
        else:
            arguments.append(f"Rainfall sensitivity: |ρ|({res_a}) ≈ |ρ|({res_b}) (~{abs(A['rho']):.2f}); resilience comparable.")
    else:
        arguments.append("Rainfall sensitivity: insufficient overlapping points to compute Pearson correlation for one or both crop types.")

    return {
        "window_years": window,
        "A": A["df"],
        "B": B["df"],
        "arguments": arguments,
        "citations": [RAINFALL_SOURCE_URL, CROPS_SOURCE_URL],
    }


#  Router 
def route_and_answer(con, q: str) -> Dict[str, Any]:
    t = q.strip()

    # Q1: compare rainfall 
    if re.search(r"compare the average annual rainfall", t, re.I):
        return answer_q1(con, t)

    # Q2
    if re.search(r"identify the district .* highest production .* lowest", t, re.I):
        return answer_q2(con, t)

    # Q3 (two variants — correlation only vs with summary)
    if re.search(r"analyze the production trend", t, re.I):
        return answer_q3(con, t)

    # Q4
    if re.search(r"policy advisor.*promote .* over .* in .*(last \d+ years)?", t, re.I):
        return answer_q4(con, t)


    
    
    return {"error": "Question pattern not recognized. Please use one of the sample formats (you can fill in any values for N, M, State, Region, Crop_Type)."}


def hybrid_check_and_refresh(con):
    prev = get_prev_totals(con)
    try:
        curr = etl.current_totals()
    except Exception:
        curr = {"rainfall_total": -1, "crops_total": -1}

    if curr["rainfall_total"] < 0 and curr["crops_total"] < 0:
        rebuild_aggregates(con)
        return

    if prev is None:
        set_prev_totals(con, curr)
        rebuild_aggregates(con)
        return

    changed = (curr["rainfall_total"] > prev["rainfall_total"]) or (curr["crops_total"] > prev["crops_total"])
    if changed:
        try:
            new_seen = etl.run_incremental_etl(prev, page_size=10000, hard_cap_pages=20)
            set_prev_totals(con, new_seen)
        except Exception:
            pass
    rebuild_aggregates(con)


st.set_page_config(page_title="Samarth: India Agri × Climate Q&A", layout="wide")
st.title("Project Samarth — Agri × Climate Q&A")


try:
    con = connect_db()
except Exception as e:
    st.error(f"Database connection failed: {e}")
    st.stop()


crop_types, regions = load_reference_lists(con)
with st.expander("Reference: Crop Types and Geographic Regions", expanded=True):
    col1, col2 = st.columns(2)
    with col1:
        st.markdown("**Crop Types (from your DB):**")
        st.write(", ".join(crop_types) if crop_types else "—")
    with col2:
        st.markdown("**Geographic Regions:**")
        st.write(", ".join(regions) if regions else "—")

# Example prompts
st.markdown("### Example Prompts")
st.markdown("""
**1**  
> Compare the average annual rainfall in Punjab and Haryana for the last 5 available years.  
> In parallel, list the top 3 most produced crops of Cereals (by volume) in each of those states during the same period.

**2**  
> Identify the district in Maharashtra with the highest production of Sugarcane in the most recent year available and compare that with the district with the lowest production of Sugarcane in Karnataka.

**3**  
> Analyze the production trend of Pulses in the Northern Plains over the last decade.  
> Correlate this trend with the corresponding climate data for the same period and provide a summary of the apparent impact.

**4**  
> A policy advisor is proposing a scheme to promote Pulses over Cereals in Northern Plains. Based on historical data from the last 7 years, what are the three most compelling data-backed arguments to support this policy?
""")

st.markdown("Enter your question in plain English following the sample templates you provided.")
q = st.text_area("Your question", height=120)

if st.button("Ask"):
    with st.spinner("Refreshing metadata (delta-only) and answering…"):
        hybrid_check_and_refresh(con)
        ans = route_and_answer(con, q or "")

    st.subheader("Answer")
    if "error" in ans:
        st.error(ans["error"])
    else:
        # Q1 render
        if "rainfall" in ans:
            st.caption(f"Years covered: {ans.get('years')}")
            st.dataframe(ans["rainfall"])
            if "top_crops" in ans:
                st.markdown("**Top crops (by total production over selected years):**")
                for state, df in ans["top_crops"].items():
                    st.markdown(f"**{state}**")
                    st.dataframe(df)

        # Q2 render
        if "max_in_x" in ans and "min_in_y" in ans:
            st.write("Most recent years used:", ans.get("years"))
            st.markdown("**Max in State_X**")
            st.dataframe(ans["max_in_x"])
            st.markdown("**Min in State_Y**")
            st.dataframe(ans["min_in_y"])

        # Q3 render
        if "table" in ans and "correlation" in ans:
            st.dataframe(ans["table"])
            st.write(f"Pearson correlation (Production vs Annual Rainfall): {ans['correlation'] if ans['correlation'] is not None else 'N/A'}")
            if ans.get("summary"):
                st.info(ans["summary"])
            if "plot" in ans and ans["plot"] is not None:
                st.plotly_chart(ans["plot"], use_container_width=True)

        # Q4 render
        if "arguments" in ans:
            st.write(f"Years window used: {ans.get('window_years')}")
            if not ans.get("A", pd.DataFrame()).empty:
                st.markdown("**Crop Type A**")
                st.dataframe(ans["A"])
            if not ans.get("B", pd.DataFrame()).empty:
                st.markdown("**Crop Type B**")
                st.dataframe(ans["B"])
            st.markdown("**Three data-backed arguments:**")
            for i, a in enumerate(ans.get("arguments", []), 1):
                st.write(f"{i}. {a}")

        st.markdown("**Citations / Sources**")
        if "citations" in ans:
            for u in ans["citations"]:
                st.markdown(f"- {u}")
        else:
            st.markdown(f"- {RAINFALL_SOURCE_URL}\n- {CROPS_SOURCE_URL}")

# Clean up
con.close()
