"""Dashboard and summary endpoints."""
from datetime import datetime
from typing import List
from fastapi import APIRouter, Depends
from sqlalchemy import func
from sqlalchemy.orm import Session

from ..database import get_db
from ..models import TruckOrder, SystemHealthLog

router = APIRouter(prefix="/dashboard", tags=["Dashboard"])


@router.get("/summary")
def get_summary(db: Session = Depends(get_db)):
    """Return high-level KPIs for the main dashboard."""
    now = datetime.utcnow()
    orders = db.query(TruckOrder).filter(TruckOrder.status != "CANCELLED").all()

    # Overall distribution (worst-of-two outcome)
    risk_dist = {"LOW": 0, "MEDIUM": 0, "HIGH": 0, "CRITICAL": 0}
    # Per-outcome distributions
    cancel_dist     = {"LOW": 0, "MEDIUM": 0, "HIGH": 0, "CRITICAL": 0}
    reschedule_dist = {"LOW": 0, "MEDIUM": 0, "HIGH": 0, "CRITICAL": 0}

    cancel_scores = []
    reschedule_scores = []
    overall_scores = []
    critical_orders = []
    high_risk_orders = []

    for o in orders:
        level     = o.risk_level              or "LOW"
        c_level   = o.cancellation_risk_level or "LOW"
        r_level   = o.reschedule_risk_level   or "LOW"
        risk_dist[level]        = risk_dist.get(level, 0) + 1
        cancel_dist[c_level]    = cancel_dist.get(c_level, 0) + 1
        reschedule_dist[r_level]= reschedule_dist.get(r_level, 0) + 1

        cancel_scores.append(o.cancellation_risk_score or 0)
        reschedule_scores.append(o.reschedule_risk_score or 0)
        overall_scores.append(o.overall_risk_score or 0)

        htp = (o.pickup_appointment - now).total_seconds() / 3600
        order_dict = {
            "id": o.id,
            "order_number": o.order_number,
            "status": o.status,
            "shipper_name": o.shipper_name,
            "carrier_name": o.carrier_name,
            "origin_facility": o.origin_facility,
            "destination": o.destination,
            "equipment_type": o.equipment_type,
            "commodity": o.commodity,
            "pickup_appointment": o.pickup_appointment.isoformat() if o.pickup_appointment else None,
            "hours_to_pickup": round(htp, 1),
            "cancellation_risk_score": o.cancellation_risk_score,
            "cancellation_risk_pct":   round((o.cancellation_risk_score or 0) * 100, 1),
            "cancellation_risk_level": o.cancellation_risk_level,
            "reschedule_risk_score":   o.reschedule_risk_score,
            "reschedule_risk_pct":     round((o.reschedule_risk_score or 0) * 100, 1),
            "reschedule_risk_level":   o.reschedule_risk_level,
            "overall_risk_score":      o.overall_risk_score,
            "overall_risk_pct":        round((o.overall_risk_score or 0) * 100, 1),
            "risk_level":              o.risk_level,
        }
        if level == "CRITICAL":
            critical_orders.append(order_dict)
        elif level == "HIGH":
            high_risk_orders.append(order_dict)

    critical_orders.sort(key=lambda x: -x["overall_risk_score"])
    high_risk_orders.sort(key=lambda x: -x["overall_risk_score"])

    n = len(orders)
    sys_health = db.query(SystemHealthLog).all()

    return {
        "total_open_orders": n,
        "risk_distribution":           {**risk_dist,     "total": n},
        "cancellation_risk_distribution": {**cancel_dist, "total": n},
        "reschedule_risk_distribution":   {**reschedule_dist, "total": n},
        "avg_cancellation_risk": round(sum(cancel_scores)     / n * 100, 1) if n else 0,
        "avg_reschedule_risk":   round(sum(reschedule_scores) / n * 100, 1) if n else 0,
        "avg_overall_risk":      round(sum(overall_scores)    / n * 100, 1) if n else 0,
        "critical_orders": critical_orders,
        "high_risk_orders": high_risk_orders[:5],
        "system_health": [
            {
                "system_name": s.system_name,
                "last_sync_at": s.last_sync_at.isoformat() if s.last_sync_at else None,
                "sync_status": s.sync_status,
                "records_synced": s.records_synced,
            }
            for s in sys_health
        ],
        "last_refresh": now.isoformat(),
    }


@router.get("/risk-timeline")
def get_risk_timeline(db: Session = Depends(get_db)):
    """
    Returns orders sorted by pickup time for a timeline / Gantt-like view.
    Useful for visualising which orders in the upcoming window are highest risk.
    """
    now = datetime.utcnow()
    orders = (
        db.query(TruckOrder)
        .filter(TruckOrder.status != "CANCELLED")
        .order_by(TruckOrder.pickup_appointment)
        .all()
    )

    return [
        {
            "order_number": o.order_number,
            "shipper_name": o.shipper_name,
            "origin_facility": o.origin_facility,
            "destination": o.destination,
            "pickup_appointment": o.pickup_appointment.isoformat() if o.pickup_appointment else None,
            "hours_to_pickup": round((o.pickup_appointment - now).total_seconds() / 3600, 1),
            "overall_risk_score": o.overall_risk_score,
            "risk_percentage": round((o.overall_risk_score or 0) * 100, 1),
            "risk_level": o.risk_level,
            "cancellation_risk_pct": round((o.cancellation_risk_score or 0) * 100, 1),
            "reschedule_risk_pct": round((o.reschedule_risk_score or 0) * 100, 1),
        }
        for o in orders
    ]


@router.get("/shipper-breakdown")
def get_shipper_breakdown(db: Session = Depends(get_db)):
    """Aggregate risk metrics grouped by shipper."""
    orders = db.query(TruckOrder).filter(TruckOrder.status != "CANCELLED").all()
    shippers: dict = {}
    for o in orders:
        sid = o.shipper_id
        if sid not in shippers:
            shippers[sid] = {
                "shipper_id": sid,
                "shipper_name": o.shipper_name,
                "order_count": 0,
                "cancel_risk_sum": 0.0,
                "reschedule_risk_sum": 0.0,
                "critical_count": 0,
                "high_count": 0,
            }
        shippers[sid]["order_count"] += 1
        shippers[sid]["cancel_risk_sum"] += o.cancellation_risk_score or 0
        shippers[sid]["reschedule_risk_sum"] += o.reschedule_risk_score or 0
        if o.risk_level == "CRITICAL":
            shippers[sid]["critical_count"] += 1
        elif o.risk_level == "HIGH":
            shippers[sid]["high_count"] += 1

    results = []
    for s in shippers.values():
        n = s["order_count"]
        results.append({
            "shipper_id": s["shipper_id"],
            "shipper_name": s["shipper_name"],
            "order_count": n,
            "avg_cancellation_risk_pct": round(s["cancel_risk_sum"] / n * 100, 1),
            "avg_reschedule_risk_pct": round(s["reschedule_risk_sum"] / n * 100, 1),
            "critical_count": s["critical_count"],
            "high_count": s["high_count"],
        })

    return sorted(results, key=lambda x: -x["avg_cancellation_risk_pct"])
