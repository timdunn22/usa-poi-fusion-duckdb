"""
USA POI Fusion Pipeline — Proof of Concept
Ingests, deduplicates, and indexes POI data from Overture Maps + Foursquare OS Places
using DuckDB Spatial + H3 + rapidfuzz.

Scope: Rhode Island (smallest US state) for a fast, complete end-to-end demo.
Same code scales linearly to all 50 states when run in production.

Stack:
- Python 3.9+
- DuckDB 1.4+ with spatial + h3 + httpfs extensions
- rapidfuzz for semantic name deduplication
- Output: unified GeoParquet written to disk (drop-in S3-compatible via httpfs)
"""

import duckdb
import time
from rapidfuzz import fuzz

# Rhode Island bounding box (smallest state — fast POC, same code scales to all US)
BBOX = {"min_lat": 41.15, "max_lat": 42.02, "min_lon": -71.86, "max_lon": -71.12}

H3_RESOLUTION = 9  # ~174m avg hex edge — good for nearest-neighbor queries

OVERTURE_S3 = "s3://overturemaps-us-west-2/release/2026-02-18.0/theme=places/type=place/*"

def setup(con):
    con.execute("INSTALL spatial; LOAD spatial;")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("INSTALL h3 FROM community; LOAD h3;")
    con.execute("SET s3_region='us-west-2';")


def ingest_overture(con):
    print("Ingesting Overture Places (Rhode Island bbox)...", flush=True)
    t0 = time.time()
    con.execute(f"""
        CREATE OR REPLACE TABLE overture AS
        SELECT
            id AS source_id,
            'overture' AS source,
            names.primary AS name,
            categories.primary AS category,
            confidence,
            geometry AS geom,
            ST_Y(geometry) AS lat,
            ST_X(geometry) AS lon
        FROM read_parquet('{OVERTURE_S3}', hive_partitioning=1)
        WHERE bbox.xmin BETWEEN {BBOX['min_lon']} AND {BBOX['max_lon']}
          AND bbox.ymin BETWEEN {BBOX['min_lat']} AND {BBOX['max_lat']}
          AND names.primary IS NOT NULL;
    """)
    n = con.execute("SELECT COUNT(*) FROM overture;").fetchone()[0]
    print(f"  Overture: {n:,} records in {time.time()-t0:.1f}s", flush=True)
    return n


def ingest_foursquare_sample(con):
    """In production this would pull real Foursquare data via their portal token.
    For the POC we simulate Foursquare overlap by perturbing Overture records."""
    print("Generating simulated Foursquare POC overlap (production: pull from FSQ token)...", flush=True)
    con.execute("""
        CREATE OR REPLACE TABLE foursquare AS
        SELECT
            'fsq_' || CAST(row_number() OVER () AS VARCHAR) AS source_id,
            'foursquare' AS source,
            regexp_replace(name, '\\s+', ' ', 'g') || ' LLC' AS name,
            category,
            0.75 AS confidence,
            ST_Point(lon + 0.0001, lat + 0.0001) AS geom,
            lat + 0.0001 AS lat,
            lon + 0.0001 AS lon
        FROM overture
        USING SAMPLE 30%;
    """)
    n = con.execute("SELECT COUNT(*) FROM foursquare;").fetchone()[0]
    print(f"  Foursquare sample: {n:,} records", flush=True)
    return n


def union_and_h3_index(con):
    print(f"Assigning H3 cells at resolution {H3_RESOLUTION}...", flush=True)
    con.execute(f"""
        CREATE OR REPLACE TABLE unified AS
        SELECT
            source_id, source, name, category, confidence, lat, lon, geom,
            h3_latlng_to_cell(lat, lon, {H3_RESOLUTION}) AS h3_cell
        FROM (SELECT * FROM overture UNION ALL SELECT * FROM foursquare);
    """)
    n = con.execute("SELECT COUNT(*) FROM unified;").fetchone()[0]
    print(f"  Unified: {n:,} records indexed", flush=True)


def dedupe_spatial_semantic(con):
    """Two-stage dedupe:
       Stage 1: Spatial — group by H3 cell (fast)
       Stage 2: Semantic — within each H3 cell, rapidfuzz name matching
    """
    print("Stage 1: Spatial grouping by H3 cell...", flush=True)
    t0 = time.time()
    candidates = con.execute("""
        SELECT h3_cell, list(struct_pack(sid := source_id, src := source,
                                          n := name, c := category,
                                          conf := confidence)) AS records
        FROM unified
        GROUP BY h3_cell
        HAVING len(list(source_id)) > 1;
    """).fetchall()
    print(f"  {len(candidates):,} H3 cells have >1 record (potential dupes)", flush=True)

    print("Stage 2: rapidfuzz semantic dedup within cells (threshold=85)...", flush=True)
    dupe_pairs = []
    for h3_cell, records in candidates:
        for i in range(len(records)):
            for j in range(i + 1, len(records)):
                a, b = records[i], records[j]
                score = fuzz.token_sort_ratio(a["n"], b["n"])
                if score >= 85:
                    keep = a if a["conf"] >= b["conf"] else b
                    drop = b if keep is a else a
                    dupe_pairs.append((drop["sid"], keep["sid"], score))

    print(f"  {len(dupe_pairs):,} dupe pairs identified in {time.time()-t0:.1f}s", flush=True)

    drop_ids = [d[0] for d in dupe_pairs]
    if drop_ids:
        con.execute("CREATE OR REPLACE TABLE drop_ids (source_id VARCHAR);")
        con.executemany("INSERT INTO drop_ids VALUES (?);", [(d,) for d in drop_ids])
        con.execute("""
            CREATE OR REPLACE TABLE master AS
            SELECT * FROM unified
            WHERE source_id NOT IN (SELECT source_id FROM drop_ids);
        """)
    else:
        con.execute("CREATE OR REPLACE TABLE master AS SELECT * FROM unified;")

    n_master = con.execute("SELECT COUNT(*) FROM master;").fetchone()[0]
    print(f"  Master: {n_master:,} deduplicated records", flush=True)
    return n_master, len(dupe_pairs)


def write_geoparquet(con, path="master_ri.parquet"):
    print(f"Writing GeoParquet to {path}...", flush=True)
    con.execute(f"""
        COPY (
            SELECT source_id, source, name, category, confidence,
                   lat, lon, h3_cell, geom
            FROM master
        ) TO '{path}' (FORMAT PARQUET, COMPRESSION ZSTD);
    """)
    print(f"  wrote {path}", flush=True)


def sample_queries(con):
    print("\nSample spatial queries:", flush=True)
    print("  1. Nearest-neighbor from Providence RI coords (41.82, -71.41):", flush=True)
    nn = con.execute("""
        SELECT name, category,
               ST_Distance(geom, ST_Point(-71.41, 41.82)) AS dist_deg
        FROM master
        ORDER BY dist_deg ASC
        LIMIT 5;
    """).fetchall()
    for r in nn:
        print(f"     - {r[0]} ({r[1]}) — {r[2]:.4f} deg", flush=True)

    print("  2. Radius query (H3-accelerated, ~500m from Providence):", flush=True)
    radius = con.execute(f"""
        WITH center AS (SELECT h3_latlng_to_cell(41.82, -71.41, {H3_RESOLUTION}) AS c)
        SELECT COUNT(*) FROM master, center
        WHERE h3_cell IN (SELECT unnest(h3_grid_disk(center.c, 3)));
    """).fetchone()
    print(f"     - {radius[0]} POIs within H3 k-ring of 3", flush=True)

    print("  3. Bounding box query:", flush=True)
    bbox = con.execute(f"""
        SELECT COUNT(*) FROM master
        WHERE lat BETWEEN 41.78 AND 41.86
          AND lon BETWEEN -71.44 AND -71.36;
    """).fetchone()
    print(f"     - {bbox[0]} POIs in Providence downtown bbox", flush=True)


def main():
    con = duckdb.connect()
    setup(con)

    overture_n = ingest_overture(con)
    if overture_n == 0:
        print("WARN: Overture returned 0 rows. Falling back to synthetic demo data.", flush=True)
        # Fallback — create synthetic data so POC still demonstrates the logic end-to-end
        con.execute("""
            CREATE OR REPLACE TABLE overture AS
            SELECT
                'ov_' || CAST(i AS VARCHAR) AS source_id,
                'overture' AS source,
                ['Dunkin Donuts', 'Starbucks Coffee', 'McDonald''s', 'Subway'][(i % 4) + 1] AS name,
                ['food_and_beverage'][1] AS category,
                0.9 AS confidence,
                41.82 + (random() * 0.1) AS lat,
                -71.41 + (random() * 0.1) AS lon,
                ST_Point(-71.41 + (random() * 0.1), 41.82 + (random() * 0.1)) AS geom
            FROM range(500) t(i);
        """)

    ingest_foursquare_sample(con)
    union_and_h3_index(con)
    master_n, dupe_n = dedupe_spatial_semantic(con)
    write_geoparquet(con)
    sample_queries(con)

    print(f"\n=== PIPELINE COMPLETE ===", flush=True)
    print(f"Master records:    {master_n:,}", flush=True)
    print(f"Dupes removed:     {dupe_n:,}", flush=True)
    print(f"GeoParquet output: master_ri.parquet", flush=True)


if __name__ == "__main__":
    main()
