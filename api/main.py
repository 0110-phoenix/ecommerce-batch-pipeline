import os
import time
import psycopg2
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="E-Commerce Batch Pipeline API")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

DB_CONFIG = {
    "host": os.environ.get("POSTGRES_HOST", "postgres"),
    "port": int(os.environ.get("POSTGRES_PORT", 5432)),
    "dbname": os.environ.get("POSTGRES_DB", "ecommerce"),
    "user": os.environ.get("POSTGRES_USER", "batch_user"),
    "password": os.environ.get("POSTGRES_PASSWORD", ""),
}

_pool = None


def get_conn():
    global _pool
    if _pool is None:
        for attempt in range(10):
            try:
                _pool = psycopg2.connect(**DB_CONFIG)
                _pool.autocommit = True
                break
            except psycopg2.OperationalError:
                time.sleep(3)
        if _pool is None:
            raise HTTPException(status_code=503, detail="database not available")
    try:
        cur = _pool.cursor()
        cur.execute("SELECT 1")
        cur.close()
    except Exception:
        _pool = psycopg2.connect(**DB_CONFIG)
        _pool.autocommit = True
    return _pool


def query_rows(sql, params=None):
    conn = get_conn()
    cur = conn.cursor()
    try:
        cur.execute(sql, params or ())
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]
    finally:
        cur.close()


@app.get("/health")
def health():
    try:
        get_conn()
        return {"status": "ok"}
    except Exception:
        raise HTTPException(status_code=503, detail="unhealthy")


@app.get("/segments")
def get_segments(
    rfm: str = Query(None, description="filter by rfm_segment"),
    limit: int = Query(50, ge=1, le=500),
):
    sql = "SELECT * FROM customer_segments"
    params = []
    if rfm:
        sql += " WHERE rfm_segment = %s"
        params.append(rfm)
    sql += " ORDER BY total_spent DESC LIMIT %s"
    params.append(limit)
    rows = query_rows(sql, params)
    return {"count": len(rows), "segments": rows}


@app.get("/segments/{user_id}")
def get_segment_by_user(user_id: int):
    rows = query_rows("SELECT * FROM customer_segments WHERE user_id = %s", (user_id,))
    if not rows:
        raise HTTPException(status_code=404, detail="user not found")
    return rows[0]


@app.get("/analytics")
def get_analytics(
    category: str = Query(None),
    limit: int = Query(50, ge=1, le=500),
):
    sql = "SELECT * FROM product_analytics"
    params = []
    if category:
        sql += " WHERE category ILIKE %s"
        params.append(f"%{category}%")
    sql += " ORDER BY revenue DESC LIMIT %s"
    params.append(limit)
    rows = query_rows(sql, params)
    return {"count": len(rows), "products": rows}


@app.get("/features")
def get_features(limit: int = Query(50, ge=1, le=500)):
    rows = query_rows(
        "SELECT * FROM ml_features ORDER BY monetary DESC LIMIT %s", (limit,))
    return {"count": len(rows), "features": rows}


@app.get("/features/{user_id}")
def get_features_by_user(user_id: int):
    rows = query_rows("SELECT * FROM ml_features WHERE user_id = %s", (user_id,))
    if not rows:
        raise HTTPException(status_code=404, detail="user not found")
    return rows[0]


@app.get("/stats")
def get_stats():
    return {
        "customer_segments": query_rows("SELECT COUNT(*) as cnt FROM customer_segments")[0]["cnt"],
        "product_analytics": query_rows("SELECT COUNT(*) as cnt FROM product_analytics")[0]["cnt"],
        "ml_features": query_rows("SELECT COUNT(*) as cnt FROM ml_features")[0]["cnt"],
    }
