"""SQLAlchemy ORM models."""
from datetime import datetime
from sqlalchemy import Column, Integer, String, Float, DateTime, Boolean, JSON, ForeignKey, Text
from sqlalchemy.orm import relationship
from .database import Base


class TruckOrder(Base):
    """Truck order from Oracle TMS."""
    __tablename__ = "truck_orders"

    id = Column(Integer, primary_key=True, index=True)
    order_number = Column(String(50), unique=True, index=True, nullable=False)
    status = Column(String(30), default="PENDING")  # PENDING, CONFIRMED, IN_TRANSIT, DELIVERED, CANCELLED
    source_system = Column(String(30), default="ORACLE_TMS")

    # Shipper info
    shipper_id = Column(String(50), nullable=False)
    shipper_name = Column(String(100))
    origin_facility = Column(String(100))
    destination = Column(String(100))

    # Load details
    carrier_id = Column(String(50))
    carrier_name = Column(String(100))
    equipment_type = Column(String(30))  # DRY_VAN, REEFER, FLATBED, TANKER
    load_weight_lbs = Column(Float)
    load_volume_cbft = Column(Float)
    commodity = Column(String(100))

    # Timing
    created_at = Column(DateTime, default=datetime.utcnow)
    pickup_appointment = Column(DateTime, nullable=False)
    delivery_appointment = Column(DateTime)
    confirmed_at = Column(DateTime)
    last_modified_at = Column(DateTime, default=datetime.utcnow)

    # History metrics (from TMS historical data)
    shipper_cancel_rate_90d = Column(Float, default=0.0)   # 0.0-1.0
    shipper_reschedule_rate_90d = Column(Float, default=0.0)
    lane_on_time_rate = Column(Float, default=1.0)          # 0.0-1.0
    modification_count = Column(Integer, default=0)
    tender_lead_time_hours = Column(Float, default=72.0)    # how far in advance tendered
    carrier_acceptance_rate = Column(Float, default=0.95)

    # Risk scores (computed) — fully independent per outcome
    cancellation_risk_score = Column(Float, default=0.0)     # 0.0–1.0  P(cancel)
    cancellation_risk_level = Column(String(15), default="LOW")
    reschedule_risk_score = Column(Float, default=0.0)       # 0.0–1.0  P(reschedule)
    reschedule_risk_level = Column(String(15), default="LOW")
    overall_risk_score = Column(Float, default=0.0)          # max(cancel, reschedule)
    risk_level = Column(String(15), default="LOW")           # LOW | MEDIUM | HIGH | CRITICAL
    risk_updated_at = Column(DateTime)

    # Relationships
    risk_factors = relationship("RiskFactor", back_populates="order", cascade="all, delete-orphan")
    production_snapshots = relationship("ProductionSnapshot", back_populates="order", cascade="all, delete-orphan")


class ProductionSnapshot(Base):
    """Production data snapshot from Rockwell MES linked to a truck order."""
    __tablename__ = "production_snapshots"

    id = Column(Integer, primary_key=True, index=True)
    order_id = Column(Integer, ForeignKey("truck_orders.id"), nullable=False)
    source_system = Column(String(30), default="ROCKWELL_MES")
    captured_at = Column(DateTime, default=datetime.utcnow)

    # Production schedule adherence
    planned_quantity = Column(Float)
    actual_quantity = Column(Float)
    schedule_adherence_pct = Column(Float)   # actual/planned * 100

    # Equipment / OEE (Overall Equipment Effectiveness)
    oee_score = Column(Float)                # 0-100
    equipment_downtime_hours = Column(Float, default=0.0)
    active_maintenance_alerts = Column(Integer, default=0)

    # Material / Inventory
    material_availability_pct = Column(Float)  # % of required materials on hand
    inventory_days_on_hand = Column(Float)

    # Labor
    staffing_level_pct = Column(Float)         # actual/planned headcount * 100

    # Quality
    quality_hold_active = Column(Boolean, default=False)
    first_pass_yield_pct = Column(Float)

    # WIP status
    wip_completion_pct = Column(Float)         # 0-100, how much of the load is produced/ready
    hours_to_ready = Column(Float)             # estimated hours until load is ready for pickup

    order = relationship("TruckOrder", back_populates="production_snapshots")


class RiskFactor(Base):
    """Individual risk factor contributing to the overall risk score."""
    __tablename__ = "risk_factors"

    id = Column(Integer, primary_key=True, index=True)
    order_id = Column(Integer, ForeignKey("truck_orders.id"), nullable=False)
    computed_at = Column(DateTime, default=datetime.utcnow)

    # Factor identity
    factor_name = Column(String(100), nullable=False)
    factor_category = Column(String(50))     # TMS, MES, CARRIER, LANE
    risk_type = Column(String(20))           # CANCELLATION, RESCHEDULE, BOTH

    # Scoring — dual weights for independent cancel / reschedule buckets
    raw_value = Column(Float)
    normalized_score = Column(Float)         # 0.0–1.0 (factor severity)
    cancel_weight = Column(Float, default=0.0)
    reschedule_weight = Column(Float, default=0.0)
    cancel_contribution = Column(Float, default=0.0)     # normalized_score × cancel_weight
    reschedule_contribution = Column(Float, default=0.0) # normalized_score × reschedule_weight

    description = Column(Text)
    recommendation = Column(Text)

    order = relationship("TruckOrder", back_populates="risk_factors")


class SystemHealthLog(Base):
    """Tracks connector health and last sync times."""
    __tablename__ = "system_health"

    id = Column(Integer, primary_key=True, index=True)
    system_name = Column(String(50), unique=True)
    last_sync_at = Column(DateTime)
    sync_status = Column(String(20), default="OK")   # OK, DEGRADED, ERROR
    records_synced = Column(Integer, default=0)
    error_message = Column(Text)
