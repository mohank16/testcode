"""Truck order endpoints."""
from datetime import datetime
from typing import List, Optional
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session

from ..database import get_db
from ..models import TruckOrder, RiskFactor, ProductionSnapshot
from ..schemas import TruckOrderDetail, RiskAssessmentOut

router = APIRouter(prefix="/orders", tags=["Orders"])


def _hours_to_pickup(order: TruckOrder) -> float:
    delta = (order.pickup_appointment - datetime.utcnow()).total_seconds() / 3600
    return round(delta, 2)


@router.get("/", response_model=List[dict])
def list_orders(
    risk_level: Optional[str] = Query(None, description="Filter by risk level: LOW, MEDIUM, HIGH, CRITICAL"),
    shipper_id: Optional[str] = Query(None),
    hours_window: Optional[int] = Query(168, description="Only orders with pickup within N hours"),
    db: Session = Depends(get_db),
):
    """List all open truck orders, optionally filtered."""
    query = db.query(TruckOrder).filter(TruckOrder.status != "CANCELLED")

    if risk_level:
        query = query.filter(TruckOrder.risk_level == risk_level.upper())
    if shipper_id:
        query = query.filter(TruckOrder.shipper_id == shipper_id)

    now = datetime.utcnow()
    orders = query.order_by(TruckOrder.pickup_appointment).all()

    results = []
    for o in orders:
        htp = _hours_to_pickup(o)
        if hours_window and htp > hours_window:
            continue
        results.append({
            "id": o.id,
            "order_number": o.order_number,
            "status": o.status,
            "shipper_id": o.shipper_id,
            "shipper_name": o.shipper_name,
            "carrier_name": o.carrier_name,
            "origin_facility": o.origin_facility,
            "destination": o.destination,
            "equipment_type": o.equipment_type,
            "commodity": o.commodity,
            "load_weight_lbs": o.load_weight_lbs,
            "pickup_appointment": o.pickup_appointment.isoformat() if o.pickup_appointment else None,
            "delivery_appointment": o.delivery_appointment.isoformat() if o.delivery_appointment else None,
            "hours_to_pickup": htp,
            "cancellation_risk_score": o.cancellation_risk_score,
            "cancellation_risk_pct":   round((o.cancellation_risk_score or 0) * 100, 1),
            "cancellation_risk_level": o.cancellation_risk_level,
            "reschedule_risk_score":   o.reschedule_risk_score,
            "reschedule_risk_pct":     round((o.reschedule_risk_score or 0) * 100, 1),
            "reschedule_risk_level":   o.reschedule_risk_level,
            "overall_risk_score":      o.overall_risk_score,
            "overall_risk_pct":        round((o.overall_risk_score or 0) * 100, 1),
            "risk_level":              o.risk_level,
            "risk_updated_at": o.risk_updated_at.isoformat() if o.risk_updated_at else None,
        })

    return results


@router.get("/{order_number}", response_model=dict)
def get_order(order_number: str, db: Session = Depends(get_db)):
    """Get full order detail including risk factors and production snapshot."""
    order = db.query(TruckOrder).filter(TruckOrder.order_number == order_number).first()
    if not order:
        raise HTTPException(status_code=404, detail=f"Order {order_number} not found")

    # Risk factors
    risk_factors = db.query(RiskFactor).filter(RiskFactor.order_id == order.id).all()

    # Latest production snapshot
    snapshot = (
        db.query(ProductionSnapshot)
        .filter(ProductionSnapshot.order_id == order.id)
        .order_by(ProductionSnapshot.captured_at.desc())
        .first()
    )

    return {
        "id": order.id,
        "order_number": order.order_number,
        "status": order.status,
        "source_system": order.source_system,
        "shipper_id": order.shipper_id,
        "shipper_name": order.shipper_name,
        "carrier_id": order.carrier_id,
        "carrier_name": order.carrier_name,
        "origin_facility": order.origin_facility,
        "destination": order.destination,
        "equipment_type": order.equipment_type,
        "commodity": order.commodity,
        "load_weight_lbs": order.load_weight_lbs,
        "load_volume_cbft": order.load_volume_cbft,
        "pickup_appointment": order.pickup_appointment.isoformat() if order.pickup_appointment else None,
        "delivery_appointment": order.delivery_appointment.isoformat() if order.delivery_appointment else None,
        "created_at": order.created_at.isoformat() if order.created_at else None,
        "last_modified_at": order.last_modified_at.isoformat() if order.last_modified_at else None,
        "hours_to_pickup": _hours_to_pickup(order),
        # TMS performance
        "shipper_cancel_rate_90d": order.shipper_cancel_rate_90d,
        "shipper_reschedule_rate_90d": order.shipper_reschedule_rate_90d,
        "lane_on_time_rate": order.lane_on_time_rate,
        "carrier_acceptance_rate": order.carrier_acceptance_rate,
        "modification_count": order.modification_count,
        "tender_lead_time_hours": order.tender_lead_time_hours,
        # Risk scores — independent per outcome
        "cancellation_risk_score": order.cancellation_risk_score,
        "cancellation_risk_pct":   round((order.cancellation_risk_score or 0) * 100, 1),
        "cancellation_risk_level": order.cancellation_risk_level,
        "reschedule_risk_score":   order.reschedule_risk_score,
        "reschedule_risk_pct":     round((order.reschedule_risk_score or 0) * 100, 1),
        "reschedule_risk_level":   order.reschedule_risk_level,
        "overall_risk_score":      order.overall_risk_score,
        "overall_risk_pct":        round((order.overall_risk_score or 0) * 100, 1),
        "risk_level":              order.risk_level,
        "risk_updated_at": order.risk_updated_at.isoformat() if order.risk_updated_at else None,
        # Risk factors breakdown — with per-outcome contributions
        "risk_factors": [
            {
                "factor_name":            f.factor_name,
                "factor_category":        f.factor_category,
                "risk_type":              f.risk_type,
                "raw_value":              f.raw_value,
                "normalized_score":       f.normalized_score,
                "score_pct":              round((f.normalized_score or 0) * 100, 1),
                "cancel_weight":          f.cancel_weight,
                "reschedule_weight":      f.reschedule_weight,
                "cancel_contribution":    f.cancel_contribution,
                "reschedule_contribution":f.reschedule_contribution,
                "description":            f.description,
                "recommendation":         f.recommendation,
            }
            for f in sorted(risk_factors, key=lambda x: -max(x.cancel_contribution or 0, x.reschedule_contribution or 0))
        ],
        # MES / production snapshot
        "production_snapshot": {
            "source_system": snapshot.source_system,
            "captured_at": snapshot.captured_at.isoformat() if snapshot.captured_at else None,
            "planned_quantity": snapshot.planned_quantity,
            "actual_quantity": snapshot.actual_quantity,
            "schedule_adherence_pct": snapshot.schedule_adherence_pct,
            "oee_score": snapshot.oee_score,
            "equipment_downtime_hours": snapshot.equipment_downtime_hours,
            "active_maintenance_alerts": snapshot.active_maintenance_alerts,
            "material_availability_pct": snapshot.material_availability_pct,
            "inventory_days_on_hand": snapshot.inventory_days_on_hand,
            "staffing_level_pct": snapshot.staffing_level_pct,
            "quality_hold_active": snapshot.quality_hold_active,
            "first_pass_yield_pct": snapshot.first_pass_yield_pct,
            "wip_completion_pct": snapshot.wip_completion_pct,
            "hours_to_ready": snapshot.hours_to_ready,
        } if snapshot else None,
    }
