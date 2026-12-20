# PostgreSQL + PostGIS Schema Plan

This document defines the planned relational and geospatial schema for serving curated Gold datasets through FastAPI. Tables are **not created or migrated in Phase 1**.

## Extensions
```sql
CREATE EXTENSION IF NOT EXISTS postgis;
```

## Planned Primary Table: `treks`
- `trek_id` `INTEGER PRIMARY KEY`
- `trek_name` `TEXT NOT NULL`
- `category` `TEXT NOT NULL`
- `difficulty` `TEXT NOT NULL`
- `starting_point` `TEXT` (nullable — ID `83` has `needs_verification`)
- `start_geom` `GEOGRAPHY(POINT, 4326)` (nullable — IDs `83, 92`)
- `start_elevation_m` `INTEGER` (nullable)
- `ending_point` `TEXT NOT NULL`
- `end_geom` `GEOGRAPHY(POINT, 4326)` (nullable — 12 records flagged `needs_verification`)
- `end_elevation_m` `INTEGER` (nullable)
- `elevation_gain_m` `INTEGER` (nullable; negative values permitted for descending trails)
- `distance_km` `DOUBLE PRECISION` (nullable)
- `duration_raw` `TEXT NOT NULL`
- `duration_min_days` `INTEGER`
- `duration_max_days` `INTEGER`
- `best_season` `TEXT NOT NULL`
- `approx_cost_raw` `TEXT`
- `cost_min_inr` `INTEGER`
- `cost_max_inr` `INTEGER`
- `has_needs_verification` `BOOLEAN NOT NULL DEFAULT FALSE`
- `potential_duplicate_group` `TEXT`
- `source_file` `TEXT NOT NULL`
- `ingested_at_utc` `TIMESTAMPTZ NOT NULL`

## Planned Indexes
- `GIST` index on `start_geom` and `end_geom` for radius/bounding-box queries
- B-tree indexes on `category`, `difficulty`, `has_needs_verification`
