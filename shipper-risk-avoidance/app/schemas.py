"""Pydantic schemas for API request/response validation."""
from datetime import datetime
from typing import List, Optional, Dict, Any
from pydantic import BaseModel


# ---------------------------------------------------------------------------
# Truck Order schemas
# ---------------------------------------------------------------------------

class TruckOrderBase(BaseModel):
    order_number: str
    status: str
    shipper_id: str
    shipper_name: Optional[str] = None
    carrier_id: Optional[str] = None
    carrier_name: Optional[str] = None
    origin_facility: Optional[str] = None
    destination: Optional[str] = None
    equipment_type: Optional[str] = None
    commodity: Optional[str] = None
    load_weight_lbs: Optional[float] = None
    pickup_appointment: datetime
    delivery_appointment: Optional[datetime] = None


class TruckOrderSummary(TruckOrderBase):
    id: int
    cancellation_risk_score: float
    reschedule_risk_score: float
    overall_risk_score: float
    risk_level: str
    risk_percentage: float
    hours_to_pickup: float
    risk_updated_at: Optional[datetime] = None

    model_config = {"from_attributes": True}

    @property
    def risk_percentage(self) -> float:
        return round(self.overall_risk_score * 100, 1)


class TruckOrderDetail(TruckOrderSummary):
    tender_lead_time_hours: Optional[float] = None
    modification_count: int = 0
    shipper_cancel_rate_90d: float = 0.0
    shipper_reschedule_rate_90d: float = 0.0
    lane_on_time_rate: float = 1.0
    carrier_acceptance_rate: float = 1.0
    created_at: Optional[datetime] = None
    last_modified_at: Optional[datetime] = None

    model_config = {"from_attributes": True}


# ---------------------------------------------------------------------------
# Risk Assessment schemas
# ---------------------------------------------------------------------------

class RiskFactorOut(BaseModel):
    name: str
    category: str
    risk_type: str
    raw_value: float
    normalized_score: float
    weight: float
    weighted_contribution: float
    score_pct: float
    description: str
    recommendation: str


class RiskAssessmentOut(BaseModel):
    order_number: str
    assessed_at: datetime
    cancellation_risk_score: float
    reschedule_risk_score: float
    overall_risk_score: float
    risk_level: str
    risk_percentage: float
    top_drivers: List[str]
    summary: str
    factors: List[RiskFactorOut]


# ---------------------------------------------------------------------------
# Dashboard / summary schemas
# ---------------------------------------------------------------------------

class RiskDistribution(BaseModel):
    LOW: int
    MEDIUM: int
    HIGH: int
    CRITICAL: int
    total: int


class DashboardSummary(BaseModel):
    total_open_orders: int
    risk_distribution: RiskDistribution
    avg_cancellation_risk: float
    avg_reschedule_risk: float
    avg_overall_risk: float
    critical_orders: List[TruckOrderSummary]
    high_risk_orders: List[TruckOrderSummary]
    system_health: List[Dict[str, Any]]
    last_refresh: datetime


# ---------------------------------------------------------------------------
# System health schema
# ---------------------------------------------------------------------------

class SystemHealthOut(BaseModel):
    system: str
    version: str
    status: str
    simulation_mode: bool
    last_checked: str
