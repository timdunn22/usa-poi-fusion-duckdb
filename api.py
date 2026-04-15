"""
USA POI Fusion — FastAPI read-only query service.
Reads master GeoParquet from S3 via DuckDB httpfs + spatial + h3.

Endpoints:
- GET /nearest?lat=&lon=&limit=5
- GET /radius?lat=&lon=&meters=500
- GET /bbox?min_lat=&min_lon=&max_lat=&max_lon=
- GET /category?cat=&limit=100

Run locally:   uvicorn api:app --reload
Deploy:        Heroku (Procfile: web: uvicorn api:app --host 0.0.0.0 --port $PORT)
"""

from fastapi import FastAPI, HTTPException, Query
import duckdb
import os

app = FastAPI(title="USA POI Fusion API", version="0.1.0")

# Parquet source — swap to S3 URL in production
PARQUET_PATH = os.environ.get("PARQUET_PATH", "master_ri.parquet")
H3_RESOLUTION = 9

def get_conn():
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial;")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("INSTALL h3 FROM community; LOAD h3;")
    if PARQUET_PATH.startswith("s3://"):
        con.execute("SET s3_region='us-west-2';")
    return con


@app.get("/")
def health():
    return {"status": "ok", "source": PARQUET_PATH}


@app.get("/nearest")
def nearest(lat: float = Query(...), lon: float = Query(...),
            limit: int = Query(5, ge=1, le=100)):
    con = get_conn()
    rows = con.execute(f"""
        SELECT source_id, source, name, category, lat, lon,
               ST_Distance(geom, ST_Point({lon}, {lat})) AS distance
        FROM read_parquet('{PARQUET_PATH}')
        ORDER BY distance ASC
        LIMIT {limit};
    """).fetchall()
    return {"query": {"lat": lat, "lon": lon, "limit": limit},
            "results": [dict(zip(["source_id", "source", "name", "category",
                                    "lat", "lon", "distance"], r)) for r in rows]}


@app.get("/radius")
def radius(lat: float, lon: float, meters: int = Query(500, ge=10, le=50000)):
    # Use H3 k-ring for fast filtering, exact distance for final check
    con = get_conn()
    # Approximate k-ring size: H3 res 9 edge ~174m
    k = max(1, int(meters / 174) + 1)
    # Degree buffer for fine filter (~111km per degree)
    deg_buffer = meters / 111000
    rows = con.execute(f"""
        WITH center AS (SELECT h3_latlng_to_cell({lat}, {lon}, {H3_RESOLUTION}) AS c),
             ring AS (SELECT unnest(h3_grid_disk(center.c, {k})) AS cell FROM center)
        SELECT source_id, source, name, category, lat, lon
        FROM read_parquet('{PARQUET_PATH}'), ring
        WHERE h3_cell = ring.cell
          AND lat BETWEEN {lat - deg_buffer} AND {lat + deg_buffer}
          AND lon BETWEEN {lon - deg_buffer} AND {lon + deg_buffer}
        LIMIT 1000;
    """).fetchall()
    return {"query": {"lat": lat, "lon": lon, "meters": meters},
            "results": [dict(zip(["source_id", "source", "name", "category",
                                    "lat", "lon"], r)) for r in rows]}


@app.get("/bbox")
def bbox(min_lat: float, min_lon: float, max_lat: float, max_lon: float):
    if min_lat >= max_lat or min_lon >= max_lon:
        raise HTTPException(400, "min must be less than max")
    con = get_conn()
    rows = con.execute(f"""
        SELECT source_id, source, name, category, lat, lon
        FROM read_parquet('{PARQUET_PATH}')
        WHERE lat BETWEEN {min_lat} AND {max_lat}
          AND lon BETWEEN {min_lon} AND {max_lon}
        LIMIT 2000;
    """).fetchall()
    return {"query": {"min_lat": min_lat, "min_lon": min_lon,
                        "max_lat": max_lat, "max_lon": max_lon},
            "count": len(rows),
            "results": [dict(zip(["source_id", "source", "name", "category",
                                    "lat", "lon"], r)) for r in rows]}


@app.get("/category")
def by_category(cat: str, limit: int = Query(100, ge=1, le=500)):
    con = get_conn()
    rows = con.execute(f"""
        SELECT source_id, source, name, category, lat, lon
        FROM read_parquet('{PARQUET_PATH}')
        WHERE category ILIKE '%' || $cat || '%'
        LIMIT {limit};
    """, {"cat": cat}).fetchall()
    return {"query": {"category": cat, "limit": limit},
            "results": [dict(zip(["source_id", "source", "name", "category",
                                    "lat", "lon"], r)) for r in rows]}
