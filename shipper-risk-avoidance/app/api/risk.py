"""Risk re-assessment endpoint — re-computes risk on demand."""
from datetime import datetime
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session

from ..database import get_db
from ..models import TruckOrder, RiskFactor, ProductionSnapshot
from ..connectors.oracle_tms import OracleTMSConnector
from ..connectors.rockwell_mes import RockwellMESConnector
from ..risk_engine.scorer import assess_risk

router = APIRouter(prefix="/risk", tags=["Risk"])

tms = OracleTMSConnector(simulation_mode=True)
mes = RockwellMESConnector(simulation_mode=True)


@router.post("/assess/{order_number}")
def reassess_order(order_number: str, db: Session = Depends(get_db)):
    """
    Re-fetch live data from TMS + MES and recompute risk for a specific order.
    """
    order = db.query(TruckOrder).filter(TruckOrder.order_number == order_number).first()
    if not order:
        raise HTTPException(status_code=404, detail=f"Order {order_number} not found")

    # Build order dict from DB record
    order_dict = {
        "order_number": order.order_number,
        "pickup_appointment": order.pickup_appointment.isoformat(),
        "shipper_cancel_rate_90d": order.shipper_cancel_rate_90d,
        "shipper_reschedule_rate_90d": order.shipper_reschedule_rate_90d,
        "tender_lead_time_hours": order.tender_lead_time_hours,
        "modification_count": order.modification_count,
        "lane_on_time_rate": order.lane_on_time_rate,
        "carrier_acceptance_rate": order.carrier_acceptance_rate,
    }

    # Fresh MES snapshot
    mes_snapshot = mes.get_production_status(order.order_number, order.pickup_appointment)

    # Compute risk
    assessment = assess_risk(order_dict, mes_snapshot)

    # Persist updated scores
    order.cancellation_risk_score = assessment.cancellation_risk_score
    order.reschedule_risk_score = assessment.reschedule_risk_score
    order.overall_risk_score = assessment.overall_risk_score
    order.risk_level = assessment.risk_level
    order.risk_updated_at = assessment.assessed_at

    # Replace risk factors
    db.query(RiskFactor).filter(RiskFactor.order_id == order.id).delete()
    for f in assessment.factors:
        db.add(RiskFactor(
            order_id=order.id,
            computed_at=assessment.assessed_at,
            factor_name=f.name,
            factor_category=f.category,
            risk_type=f.risk_type,
            raw_value=f.raw_value,
            normalized_score=f.normalized_score,
            weight=f.weight,
            weighted_contribution=f.weighted_contribution,
            description=f.description,
            recommendation=f.recommendation,
        ))

    # Update production snapshot
    db.query(ProductionSnapshot).filter(ProductionSnapshot.order_id == order.id).delete()
    db.add(ProductionSnapshot(
        order_id=order.id,
        source_system="ROCKWELL_MES",
        captured_at=datetime.utcnow(),
        planned_quantity=mes_snapshot.get("planned_quantity"),
        actual_quantity=mes_snapshot.get("actual_quantity"),
        schedule_adherence_pct=mes_snapshot.get("schedule_adherence_pct"),
        oee_score=mes_snapshot.get("oee_score"),
        equipment_downtime_hours=mes_snapshot.get("equipment_downtime_hours", 0),
        active_maintenance_alerts=mes_snapshot.get("active_maintenance_alerts", 0),
        material_availability_pct=mes_snapshot.get("material_availability_pct"),
        inventory_days_on_hand=mes_snapshot.get("inventory_days_on_hand"),
        staffing_level_pct=mes_snapshot.get("staffing_level_pct"),
        quality_hold_active=mes_snapshot.get("quality_hold_active", False),
        first_pass_yield_pct=mes_snapshot.get("first_pass_yield_pct"),
        wip_completion_pct=mes_snapshot.get("wip_completion_pct"),
        hours_to_ready=mes_snapshot.get("hours_to_ready"),
    ))

    db.commit()

    return {
        "order_number": order_number,
        "message": "Risk assessment updated",
        **assessment.to_dict(),
    }


@router.post("/assess-all")
def reassess_all(db: Session = Depends(get_db)):
    """Re-assess all open orders in bulk."""
    orders = db.query(TruckOrder).filter(TruckOrder.status != "CANCELLED").all()
    updated = 0
    for order in orders:
        order_dict = {
            "order_number": order.order_number,
            "pickup_appointment": order.pickup_appointment.isoformat(),
            "shipper_cancel_rate_90d": order.shipper_cancel_rate_90d,
            "shipper_reschedule_rate_90d": order.shipper_reschedule_rate_90d,
            "tender_lead_time_hours": order.tender_lead_time_hours,
            "modification_count": order.modification_count,
            "lane_on_time_rate": order.lane_on_time_rate,
            "carrier_acceptance_rate": order.carrier_acceptance_rate,
        }
        mes_snapshot = mes.get_production_status(order.order_number, order.pickup_appointment)
        assessment = assess_risk(order_dict, mes_snapshot)

        order.cancellation_risk_score = assessment.cancellation_risk_score
        order.reschedule_risk_score = assessment.reschedule_risk_score
        order.overall_risk_score = assessment.overall_risk_score
        order.risk_level = assessment.risk_level
        order.risk_updated_at = assessment.assessed_at
        updated += 1

    db.commit()
    return {"message": f"Re-assessed {updated} orders", "count": updated}
