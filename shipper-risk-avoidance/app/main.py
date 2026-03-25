"""
Shipper Risk Avoidance Application
====================================
FastAPI application that aggregates data from Oracle TMS and Rockwell MES
to compute the likelihood of truck order cancellation or reschedule.

Run:
    uvicorn app.main:app --reload --port 8000
"""
from datetime import datetime
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from fastapi.middleware.cors import CORSMiddleware
import os

from .database import engine, Base
from .api import orders, dashboard, risk

# Create all tables on startup
Base.metadata.create_all(bind=engine)

app = FastAPI(
    title="Shipper Risk Avoidance",
    description=(
        "Operational risk scoring for truck orders. "
        "Aggregates data from Oracle TMS (ERP) and Rockwell FactoryTalk MES "
        "to predict cancellation and reschedule likelihood."
    ),
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# API routes
app.include_router(orders.router, prefix="/api")
app.include_router(dashboard.router, prefix="/api")
app.include_router(risk.router, prefix="/api")


# Static files for the frontend dashboard
_static_dir = os.path.join(os.path.dirname(os.path.dirname(__file__)), "static")
if os.path.isdir(_static_dir):
    app.mount("/static", StaticFiles(directory=_static_dir), name="static")

    @app.get("/")
    def serve_index():
        return FileResponse(os.path.join(_static_dir, "index.html"))

    @app.get("/order/{order_number}")
    def serve_order_detail(order_number: str):
        return FileResponse(os.path.join(_static_dir, "order_detail.html"))


@app.get("/api/health")
def health():
    return {
        "status": "ok",
        "service": "Shipper Risk Avoidance",
        "timestamp": datetime.utcnow().isoformat(),
    }
