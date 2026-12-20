# `Trek_100.csv` Raw Schema & Quality Contract

- **Source File:** `pipeline/data/raw/treks/Trek_100.csv` (immutable Raw layer — never overwrite)
- **Baseline Size:** `15,251 bytes`
- **Baseline SHA-256:** `D90A72141D8AB5EAA710714A3487D9E545CB5560203A9083FB31AC0EE9A6F8B4`
- **Dimensions:** `100` data rows (`trek_id` `1`–`100`), `16` columns

## 1. Raw Column Contract

| # | Column | Raw Type | Target Silver Type | Nullable in Silver | Notes |
|---:|---|---|---|---|---|
| 1 | `trek_id` | integer string | `INT` (PK) | No | Unique sequential IDs `1`–`100` |
| 2 | `trek_name` | string | `STRING` | No | Contains en-dash (`–`, U+2013) in composite names |
| 3 | `category` | string | `STRING` | No | `Beginner`, `Moderate`, `Difficult`, `Hidden/Lesser-known` |
| 4 | `starting_point` | string | `STRING` | Yes | `needs_verification` on ID `83` → `null` |
| 5 | `start_lat` | numeric string / token | `DOUBLE` | Yes | `needs_verification` on IDs `83, 92` → `null` |
| 6 | `start_lon` | numeric string / token | `DOUBLE` | Yes | `needs_verification` on IDs `83, 92` → `null` |
| 7 | `start_elevation` | numeric string / token | `INT` (meters) | Yes | `needs_verification` on ID `83` → `null` |
| 8 | `ending_point` | string | `STRING` | No | All 100 rows populated |
| 9 | `end_lat` | numeric string / token | `DOUBLE` | Yes | `needs_verification` on 12 IDs → `null` |
| 10 | `end_lon` | numeric string / token | `DOUBLE` | Yes | `needs_verification` on 12 IDs → `null` |
| 11 | `end_elevation` | numeric string / token | `INT` (meters) | Yes | `needs_verification` on ID `83` → `null` |
| 12 | `distance_km` | numeric string / token | `DOUBLE` (km) | Yes | `needs_verification` on ID `83` → `null` |
| 13 | `duration_days` | string | `STRING` + `duration_min_days`, `duration_max_days` (`INT`) | No | Single integers (`1`, `2`) and en-dash ranges (`1–2`, `14–16`) |
| 14 | `difficulty` | string | `STRING` | No | Uses ASCII hyphen (`Easy-Moderate`, `Moderate-Difficult`, `Very Difficult`, `Extreme`) |
| 15 | `best_season` | string | `STRING` | No | En-dash month ranges (`Sep–Jun`) and `All year` |
| 16 | `approx_cost` | string | `STRING` + `cost_min_inr`, `cost_max_inr` (`INT`) | Yes | Currency strings (`₹2,500–₹4,000`); `needs_verification` on ID `83` → `null` |

## 2. Known Source Anomalies (Do Not Fabricate Values)

- **Placeholder values (`needs_verification`):** 12 records, 33 cells total
  - IDs `55, 78, 84, 85, 86, 87, 88, 90, 91, 98`: `end_lat`, `end_lon`
  - ID `92` (*Jadung Valley*): `start_lat`, `start_lon`, `end_lat`, `end_lon`
  - ID `83` (*Paniya Top*): `starting_point`, `start_lat`, `start_lon`, `start_elevation`, `end_lat`, `end_lon`, `end_elevation`, `distance_km`, `approx_cost`
- **No duplicate `trek_id` or exact full-row duplicates.**
- **Near-duplicate route candidates (flag in Silver/Gold; do not silently drop):**
  - `40` (*Kedarnath–Vasuki Tal*) & `57` (*Vasuki Tal*)
  - `59` (*Tapovan*) & `60` (*Gaumukh–Tapovan*)
  - `86` (*Dharali–Saptal*) & `88` (*Saptal*)
  - `93` (*Malla–Kush Kalyan*) & `96` (*Kush Kalyan Bugyal*)
- **Negative elevation change (`end_elevation < start_elevation`, valid trails):** IDs `13, 17, 18, 19, 23, 39`.
- **Bounding box check (Uttarakhand):** expected approximate bounds `lat ∈ [28.7, 31.5]`, `lon ∈ [77.5, 81.1]`.

## 3. Planned Silver & Gold Additions (Phase 2)

- **Silver (`pipeline/data/silver/`):** typed Parquet with parsed `duration_min_days`, `duration_max_days`, `cost_min_inr`, `cost_max_inr`, `elevation_gain_m`, explicit boolean quality flags (`has_valid_start_coords`, `has_valid_end_coords`, `has_needs_verification`, `potential_duplicate_group`), and lineage metadata (`source_file`, `ingested_at_utc`, `raw_record_count`).
- **Gold (`pipeline/data/gold/`):** discovery-ready curated tables (trek catalog, difficulty/region/season aggregations, data-completeness summary) optimized for PostGIS import, Databricks SQL, and FastAPI endpoints.
