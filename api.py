from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware

BASE_DIR = Path(__file__).resolve().parent
DATA_PATHS = {
    "category_sales": BASE_DIR / "category_sales",
    "top_products": BASE_DIR / "top_products",
    "kpis": BASE_DIR / "kpis",
    "anomalies": BASE_DIR / "anomalies",
    "ml_features": BASE_DIR / "ml_features",
}

app = FastAPI(
    title="E-Commerce Analytics API",
    description="REST API for the real-time analytics outputs produced by the existing Spark/Kafka pipeline.",
    version="1.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)


def read_latest_csv(folder: Path) -> pd.DataFrame:
    if not folder.exists() or not folder.is_dir():
        raise FileNotFoundError(f"Directory not found: {folder}")

    csv_files = sorted(folder.glob("*.csv"), key=lambda f: f.stat().st_mtime, reverse=True)
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in: {folder}")

    return pd.read_csv(csv_files[0])


def to_records(df: pd.DataFrame, limit: Optional[int] = None) -> List[Dict[str, Any]]:
    if df.empty:
        return []
    if limit is not None:
        df = df.head(limit)
    return df.fillna("").to_dict(orient="records")


def handle_csv_response(path_key: str, limit: Optional[int] = None) -> Dict[str, Any]:
    try:
        df = read_latest_csv(DATA_PATHS[path_key])
        return {"data": to_records(df, limit)}
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/")
def root() -> Dict[str, Any]:
    return {
        "message": "E-Commerce Analytics FastAPI is running.",
        "endpoints": [
            "/kpis",
            "/top-products",
            "/category-sales",
            "/anomalies",
            "/ml-features",
        ],
    }


@app.get("/kpis")
def get_kpis() -> Dict[str, Any]:
    return handle_csv_response("kpis", limit=1)


@app.get("/top-products")
def get_top_products(limit: int = 50) -> Dict[str, Any]:
    return handle_csv_response("top_products", limit=limit)


@app.get("/category-sales")
def get_category_sales(limit: int = 100) -> Dict[str, Any]:
    return handle_csv_response("category_sales", limit=limit)


@app.get("/anomalies")
def get_anomalies(limit: int = 100) -> Dict[str, Any]:
    return handle_csv_response("anomalies", limit=limit)


@app.get("/ml-features")
def get_ml_features(limit: int = 100) -> Dict[str, Any]:
    return handle_csv_response("ml_features", limit=limit)
