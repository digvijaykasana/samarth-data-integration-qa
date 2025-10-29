# Project Samarth — Agri × Climate Q&A System

An end-to-end prototype that answers natural-language questions about India’s agriculture and climate using live datasets from data.gov.in. The system integrates district-wise agricultural production with rainfall data, normalizes them into a unified analytical model in DuckDB, and exposes a Streamlit UI for question answering with full citations.

---

## Vision

Government portals like data.gov.in host thousands of high-granularity datasets across ministries, but the formats and codes vary widely. Project Samarth aligns agriculture and meteorology data into a single analytical layer so policymakers and researchers can ask complex questions and get traceable, data-backed answers.

Example questions the system supports:

- Compare the average annual rainfall in two states for the last N available years and list the top M most produced crops of a given crop type in the same window.
- Identify the district with the highest production of a crop in State X (most recent year) and the district with the lowest production in State Y.
- Analyze the production trend of a crop type in a region over the last decade and correlate it with rainfall.
- Generate three data-backed arguments for a policy proposal to promote Crop_Type_A over Crop_Type_B in a region using the last N years of data.

---

## Architecture Overview

    +-----------------------------+
    |        data.gov.in          |
    |  - Agriculture (MoA&FW)     |
    |  - Rainfall (IMD)           |
    +--------------+--------------+
                   |
             Incremental ETL
             (samarth_etl.py)
                   |
           +-------v--------+
           |    DuckDB      |
           |----------------|
           | rainfall_norm  |
           | crops_norm     |
           | region_year_*  |
           | merged_region_ |
           |   year         |
           | meta_api_totals|
           +-------+--------+
                   |
          Aggregation Refresh
                   |
           +-------v--------+
           |   Streamlit    |
           | (Q&A frontend) |
           +-------+--------+
                   |
            Answers with
               tables,
             charts, and
             citations


---

## Components

### 1) ETL Pipeline (samarth_etl.py)

Responsibilities:
- Fetch live CSV/JSON assets from data.gov.in for:
  - District-wise, season-wise crop production.
  - Sub-divisional monthly rainfall (aggregated to annual for this prototype).
- Normalize column names, units, and categorical values.
- Clean and standardize crop names and crop-type buckets.
- Write to DuckDB base tables:
  - `crops_norm(State, Region, YEAR, Crop, Season, District, Area, Production, crop_type)`
  - `rainfall_norm(State, Region, YEAR, ANNUAL)`
- Maintain `meta_api_totals` to detect when source totals change and only fetch new pages.
- Rebuild aggregates into:
  - `region_year_rainfall(Region, YEAR, mean_annual_rainfall_mm)`
  - `region_year_crops(Region, YEAR, crop_type, total_production_tonnes, total_area_hectares)`
  - `merged_region_year(Region, YEAR, crop_type, total_production_tonnes, total_area_hectares, mean_annual_rainfall_mm)`

Key normalization notes:
- Units: area to hectares, production to tonnes.
- Crop canonicalization: fixes misspellings and variants (e.g., Arecanut vs Arcanut, Pomegranate vs Pome Granet, Radish vs Redish), removes parentheses and punctuation where needed.
- A sanitized crop-key is computed as `lower(regexp_replace(Crop, '[^A-Za-z0-9]', ''))` to make matching robust to spaces, hyphens, slashes, ampersands, and qualifiers like `(Autumn)`.

### 2) Database Schema (DuckDB)

Base tables:
- `rainfall_norm(State, Region, YEAR, ANNUAL)`
- `crops_norm(State, Region, YEAR, Crop, Season, District, Area, Production, crop_type)`

Aggregates:
- `region_year_rainfall(Region, YEAR, mean_annual_rainfall_mm)`
- `region_year_crops(Region, YEAR, crop_type, total_production_tonnes, total_area_hectares)`
- `merged_region_year(Region, YEAR, crop_type, total_production_tonnes, total_area_hectares, mean_annual_rainfall_mm)`
- `meta_api_totals(key, value)` tracks last-seen API totals for incremental refresh.

### 3) Frontend (streamlit_app.py)

Features:
- Reference panel that lists available crop types and regions directly from the DB.
- Example prompts for each supported question pattern (Q1–Q4).
- Input box for free-form questions.
- Output includes:
  - Dataframes for intermediate results.
  - Plotly chart for trend analysis (Q3).
  - Clear year windows used.
  - Citations of the exact source datasets.

Key functions:
- `connect_db()`: Opens `samarth_data.duckdb`. If the DB is locked, creates a temporary copy for read-only continuity.
- `rebuild_aggregates()`: Recomputes region- and merge-level tables deterministically.
- `hybrid_check_and_refresh()`: Compares `meta_api_totals` with current API counts; if new data is detected, runs incremental ETL then rebuilds aggregates.
- `route_and_answer()`: Routes the user question to the appropriate handler based on regex patterns.

---

## Intelligent Q&A Handlers

All handlers are designed to be tolerant to text variations and dataset inconsistencies. They return structured objects that the UI renders with tables, optional charts, and citations.

### Q1: Rainfall Comparison and Top Crops

Pattern:
- Compare average annual rainfall in State_X and State_Y for the last N available years.
- Optionally, list top M most produced crops for a chosen crop_type over the same years.

Logic:
1. Parse states and find an overlapping year window across rainfall and crops for both states.
2. Compute average annual rainfall by state in that window.
3. If requested, list top M crops by total production for a given `crop_type` per state.

Returns:
- Dataframe of rainfall averages with years covered.
- Optional dataframes of top crops by state.
- Citations to rainfall and crop datasets.

### Q2: District Extremes for a Crop

Pattern:
- Identify the district with the highest production of Crop_Z in State_X (most recent available year) and the district with the lowest production in State_Y.

Normalization and matching:
- A sanitized crop-key is computed in Python and in SQL: `lower(regexp_replace(Crop, '[^A-Za-z0-9]', ''))`.
- First, attempt equality on sanitized keys for the most recent year; if no rows are found, fallback to `ILIKE '%raw crop%'`.

Logic:
1. Determine most recent year per state with non-null production for the crop using sanitized equality, with fallback to `ILIKE`.
2. For that year:
   - Highest district in State X by `SUM(Production)`.
   - Lowest district in State Y by `SUM(Production)`.

Returns:
- Most recent year used per state.
- Two single-row dataframes for the districts and their production.
- Citation to crop dataset.

### Q3: Production Trend vs Rainfall (Correlation)

Pattern:
- Analyze production trends for a crop_type in a region over the last decade and correlate with rainfall.

Logic:
1. Query `merged_region_year` for the region and crop_type.
2. Select a 10-year window (or smaller if fewer years).
3. Compute Pearson correlation between `total_production_tonnes` and `mean_annual_rainfall_mm`.
4. Plot dual-axis trend using Plotly if available.
5. Optionally produce a one-line summary when requested in the prompt.

Returns:
- Windowed dataframe, correlation value, optional summary, chart.
- Citations to both datasets.

### Q4: Policy Argument Builder

Pattern:
- Promote Crop_Type_A over Crop_Type_B in Region_Y for the last N years and return three data-backed arguments.

Logic:
1. Resolve crop_type labels present in the region (case-insensitive).
2. Pull last N years of both crop types from `merged_region_year`.
3. Build three arguments based on:
   - Production trend (increasing, decreasing, stable).
   - Area trend (farmer allocation over time).
   - Rainfall resilience measured by absolute correlation magnitude |rho|.
4. Return the sliced dataframes for both crop types and the argument strings.

Returns:
- Years used, per-type dataframes, three argument strings, citations.

---

## Data Flow

1. App boot:
   - `connect_db()` ensures base and aggregate tables exist.
2. Metadata check:
   - `hybrid_check_and_refresh()` compares `meta_api_totals` to live counts.
   - If changed, ETL pulls only new data and rebuilds aggregates.
3. User asks question:
   - `route_and_answer()` dispatches to Q1–Q4, which execute SQL over DuckDB.
4. Output:
   - Streamlit renders dataframes and optional charts, plus citations.

---

## Setup

pip install -r requirements.txt
