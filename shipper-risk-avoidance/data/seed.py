"""
Seed script — populates the database with simulated orders from Oracle TMS + Rockwell MES
and computes initial risk scores for all of them.

Run from project root:
    python -m data.seed
"""
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from datetime import datetime
from dateutil import parser as dtparser

from app.database import SessionLocal, engine, Base
from app.models import TruckOrder, RiskFactor, ProductionSnapshot, SystemHealthLog
from app.connectors.oracle_tms import OracleTMSConnector
from app.connectors.rockwell_mes import RockwellMESConnector
from app.risk_engine.scorer import assess_risk

Base.metadata.create_all(bind=engine)

def seed():
    db = SessionLocal()
    tms = OracleTMSConnector(simulation_mode=True)
    mes = RockwellMESConnector(simulation_mode=True)

    # Clear existing data
    db.query(RiskFactor).delete()
    db.query(ProductionSnapshot).delete()
    db.query(TruckOrder).delete()
    db.query(SystemHealthLog).delete()
    db.commit()

    orders_data = tms.get_open_orders(horizon_hours=168)
    print(f"Fetched {len(orders_data)} orders from Oracle TMS (simulation)")

    seeded = 0
    for od in orders_data:
        pickup_dt = dtparser.parse(od["pickup_appointment"]).replace(tzinfo=None)

        # Fetch MES snapshot
        mes_snapshot = mes.get_production_status(od["order_number"], pickup_dt)

        # Compute risk
        assessment = assess_risk(od, mes_snapshot)

        # Persist order
        order = TruckOrder(
            order_number=od["order_number"],
            status=od["status"],
            source_system="ORACLE_TMS",
            shipper_id=od["shipper_id"],
            shipper_name=od["shipper_name"],
            carrier_id=od["carrier_id"],
            carrier_name=od["carrier_name"],
            origin_facility=od["origin_facility"],
            destination=od["destination"],
            equipment_type=od["equipment_type"],
            commodity=od["commodity"],
            load_weight_lbs=od["load_weight_lbs"],
            load_volume_cbft=od["load_volume_cbft"],
            pickup_appointment=pickup_dt,
            delivery_appointment=dtparser.parse(od["delivery_appointment"]).replace(tzinfo=None),
            created_at=dtparser.parse(od["created_at"]).replace(tzinfo=None),
            last_modified_at=dtparser.parse(od["last_modified_at"]).replace(tzinfo=None),
            shipper_cancel_rate_90d=od["shipper_cancel_rate_90d"],
            shipper_reschedule_rate_90d=od["shipper_reschedule_rate_90d"],
            lane_on_time_rate=od["lane_on_time_rate"],
            carrier_acceptance_rate=od["carrier_acceptance_rate"],
            modification_count=od["modification_count"],
            tender_lead_time_hours=od["tender_lead_time_hours"],
            cancellation_risk_score=assessment.cancellation_risk_score,
            cancellation_risk_level=assessment.cancellation_risk_level,
            reschedule_risk_score=assessment.reschedule_risk_score,
            reschedule_risk_level=assessment.reschedule_risk_level,
            overall_risk_score=assessment.overall_risk_score,
            risk_level=assessment.risk_level,
            risk_updated_at=assessment.assessed_at,
        )
        db.add(order)
        db.flush()

        # Persist risk factors
        for f in assessment.factors:
            db.add(RiskFactor(
                order_id=order.id,
                computed_at=assessment.assessed_at,
                factor_name=f.name,
                factor_category=f.category,
                risk_type=f.risk_type,
                raw_value=f.raw_value,
                normalized_score=f.normalized_score,
                cancel_weight=f.cancel_weight,
                reschedule_weight=f.reschedule_weight,
                cancel_contribution=f.cancel_contribution,
                reschedule_contribution=f.reschedule_contribution,
                description=f.description,
                recommendation=f.recommendation,
            ))

        # Persist MES snapshot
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

        seeded += 1
        print(
            f"  [{assessment.risk_level:8s}] {od['order_number']} | "
            f"Cancel: {assessment.cancellation_risk_score:.1%} [{assessment.cancellation_risk_level}] | "
            f"Reschedule: {assessment.reschedule_risk_score:.1%} [{assessment.reschedule_risk_level}]"
        )

    # System health records
    for sys_name in ["Oracle TMS", "Rockwell MES"]:
        db.add(SystemHealthLog(
            system_name=sys_name,
            last_sync_at=datetime.utcnow(),
            sync_status="OK",
            records_synced=seeded,
        ))

    db.commit()
    db.close()
    print(f"\nSeeded {seeded} orders successfully.")

if __name__ == "__main__":
    seed()
