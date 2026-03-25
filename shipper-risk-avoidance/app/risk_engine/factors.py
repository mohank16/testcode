"""
Risk Factor Calculators
-----------------------
Each function takes raw data and returns a normalized score in [0.0, 1.0]
where 0.0 = no risk and 1.0 = maximum risk.

Factors are grouped into two families:
  - TMS factors  → primarily drive cancellation risk
  - MES factors  → primarily drive reschedule risk
Both types can influence overall risk.
"""
from dataclasses import dataclass
from typing import Optional


@dataclass
class FactorResult:
    name: str
    category: str          # TMS | MES | CARRIER | LANE
    risk_type: str         # CANCELLATION | RESCHEDULE | BOTH
    raw_value: float
    normalized_score: float   # 0.0 – 1.0
    weight: float
    description: str
    recommendation: str

    @property
    def weighted_contribution(self) -> float:
        return self.normalized_score * self.weight


# ============================================================
# TMS / ERP Risk Factors  (primarily cancellation risk)
# ============================================================

def factor_shipper_cancel_history(cancel_rate_90d: float) -> FactorResult:
    """
    Historical 90-day shipper cancellation rate.
    Benchmarks:  <2% = excellent, 2-8% = normal, 8-15% = elevated, >15% = high
    """
    # Piecewise linear normalization
    if cancel_rate_90d <= 0.02:
        score = cancel_rate_90d / 0.02 * 0.15
    elif cancel_rate_90d <= 0.08:
        score = 0.15 + (cancel_rate_90d - 0.02) / 0.06 * 0.35
    elif cancel_rate_90d <= 0.15:
        score = 0.50 + (cancel_rate_90d - 0.08) / 0.07 * 0.30
    else:
        score = min(1.0, 0.80 + (cancel_rate_90d - 0.15) / 0.15 * 0.20)

    return FactorResult(
        name="Shipper Cancellation History",
        category="TMS",
        risk_type="CANCELLATION",
        raw_value=cancel_rate_90d,
        normalized_score=round(score, 4),
        weight=0.20,
        description=f"Shipper 90-day cancellation rate: {cancel_rate_90d:.1%}",
        recommendation=(
            "Review shipper reliability program and consider requiring advance deposit"
            if score > 0.50 else "Monitor — no immediate action required"
        ),
    )


def factor_shipper_reschedule_history(reschedule_rate_90d: float) -> FactorResult:
    """
    Historical 90-day shipper reschedule rate.
    Benchmarks: <5% = excellent, 5-15% = normal, 15-25% = elevated, >25% = high
    """
    if reschedule_rate_90d <= 0.05:
        score = reschedule_rate_90d / 0.05 * 0.10
    elif reschedule_rate_90d <= 0.15:
        score = 0.10 + (reschedule_rate_90d - 0.05) / 0.10 * 0.30
    elif reschedule_rate_90d <= 0.25:
        score = 0.40 + (reschedule_rate_90d - 0.15) / 0.10 * 0.35
    else:
        score = min(1.0, 0.75 + (reschedule_rate_90d - 0.25) / 0.20 * 0.25)

    return FactorResult(
        name="Shipper Reschedule History",
        category="TMS",
        risk_type="RESCHEDULE",
        raw_value=reschedule_rate_90d,
        normalized_score=round(score, 4),
        weight=0.15,
        description=f"Shipper 90-day reschedule rate: {reschedule_rate_90d:.1%}",
        recommendation=(
            "Establish flexible appointment windows or contingency carrier"
            if score > 0.40 else "Standard monitoring"
        ),
    )


def factor_lead_time(tender_lead_time_hours: float) -> FactorResult:
    """
    Hours between order tender and pickup.
    Very short lead times drastically increase both cancellation and reschedule risk.
    """
    if tender_lead_time_hours >= 72:
        score = 0.05
    elif tender_lead_time_hours >= 48:
        score = 0.15
    elif tender_lead_time_hours >= 24:
        score = 0.35
    elif tender_lead_time_hours >= 12:
        score = 0.60
    elif tender_lead_time_hours >= 6:
        score = 0.80
    else:
        score = 0.95

    return FactorResult(
        name="Order Lead Time",
        category="TMS",
        risk_type="BOTH",
        raw_value=tender_lead_time_hours,
        normalized_score=round(score, 4),
        weight=0.15,
        description=f"Tender lead time: {tender_lead_time_hours:.1f} hours before pickup",
        recommendation=(
            "Escalate to dispatcher — insufficient lead time for reliable execution"
            if score >= 0.60 else "Adequate lead time"
        ),
    )


def factor_order_modifications(modification_count: int) -> FactorResult:
    """
    Number of times the order has been modified since creation.
    Frequent changes signal instability.
    """
    if modification_count == 0:
        score = 0.0
    elif modification_count == 1:
        score = 0.20
    elif modification_count == 2:
        score = 0.40
    elif modification_count == 3:
        score = 0.60
    elif modification_count == 4:
        score = 0.75
    else:
        score = min(1.0, 0.75 + (modification_count - 4) * 0.05)

    return FactorResult(
        name="Order Modification Count",
        category="TMS",
        risk_type="BOTH",
        raw_value=float(modification_count),
        normalized_score=round(score, 4),
        weight=0.10,
        description=f"Order has been modified {modification_count} time(s)",
        recommendation=(
            "Contact shipper to confirm final order details"
            if score >= 0.40 else "No action needed"
        ),
    )


def factor_lane_reliability(lane_on_time_rate: float) -> FactorResult:
    """
    Historical on-time performance for this lane.
    Low lane reliability elevates reschedule risk.
    """
    score = max(0.0, min(1.0, (1.0 - lane_on_time_rate) * 2.5))

    return FactorResult(
        name="Lane Reliability",
        category="LANE",
        risk_type="RESCHEDULE",
        raw_value=lane_on_time_rate,
        normalized_score=round(score, 4),
        weight=0.10,
        description=f"Lane on-time delivery rate: {lane_on_time_rate:.1%}",
        recommendation=(
            "Pad delivery window; consider premium carrier on this lane"
            if score > 0.40 else "Lane performance acceptable"
        ),
    )


def factor_carrier_acceptance(carrier_acceptance_rate: float) -> FactorResult:
    """
    Carrier acceptance rate — carriers with low acceptance rates may drop the load
    last minute, forcing a reschedule or cancellation.
    """
    score = max(0.0, min(1.0, (1.0 - carrier_acceptance_rate) * 3.0))

    return FactorResult(
        name="Carrier Acceptance Rate",
        category="CARRIER",
        risk_type="CANCELLATION",
        raw_value=carrier_acceptance_rate,
        normalized_score=round(score, 4),
        weight=0.10,
        description=f"Carrier historical acceptance rate: {carrier_acceptance_rate:.1%}",
        recommendation=(
            "Consider backup carrier assignment"
            if score > 0.30 else "Carrier reliability acceptable"
        ),
    )


# ============================================================
# MES / Production Risk Factors  (primarily reschedule risk)
# ============================================================

def factor_schedule_adherence(schedule_adherence_pct: float) -> FactorResult:
    """
    Production output as % of plan.
    Below-plan production directly threatens shipment readiness.
    """
    # >100% = overperforming (low risk), <80% = high risk
    if schedule_adherence_pct >= 95:
        score = 0.0
    elif schedule_adherence_pct >= 85:
        score = (95 - schedule_adherence_pct) / 10 * 0.25
    elif schedule_adherence_pct >= 75:
        score = 0.25 + (85 - schedule_adherence_pct) / 10 * 0.35
    elif schedule_adherence_pct >= 60:
        score = 0.60 + (75 - schedule_adherence_pct) / 15 * 0.25
    else:
        score = min(1.0, 0.85 + (60 - schedule_adherence_pct) / 60 * 0.15)

    return FactorResult(
        name="Production Schedule Adherence",
        category="MES",
        risk_type="RESCHEDULE",
        raw_value=schedule_adherence_pct,
        normalized_score=round(score, 4),
        weight=0.20,
        description=f"Production at {schedule_adherence_pct:.1f}% of planned output",
        recommendation=(
            "Expedite production or notify carrier of potential reschedule"
            if score > 0.50 else "Production on track"
        ),
    )


def factor_oee(oee_score: float) -> FactorResult:
    """
    Overall Equipment Effectiveness.
    World-class = 85%, typical = 60%, poor = <50%.
    """
    if oee_score >= 85:
        score = 0.0
    elif oee_score >= 70:
        score = (85 - oee_score) / 15 * 0.30
    elif oee_score >= 55:
        score = 0.30 + (70 - oee_score) / 15 * 0.40
    else:
        score = min(1.0, 0.70 + (55 - oee_score) / 55 * 0.30)

    return FactorResult(
        name="Equipment OEE",
        category="MES",
        risk_type="RESCHEDULE",
        raw_value=oee_score,
        normalized_score=round(score, 4),
        weight=0.10,
        description=f"OEE: {oee_score:.1f}% (world-class benchmark: 85%)",
        recommendation=(
            "Review maintenance schedule; consider alternate production line"
            if score > 0.40 else "Equipment performance adequate"
        ),
    )


def factor_wip_completion(wip_completion_pct: float, hours_to_pickup: float) -> FactorResult:
    """
    WIP completion vs time remaining to pickup.
    If WIP is far from 100% with little time to pickup, risk is high.
    """
    # Deadline pressure: expected completion based on linear extrapolation
    if hours_to_pickup <= 0:
        score = 1.0 if wip_completion_pct < 100 else 0.0
    else:
        # How much WIP needs to be completed per remaining hour
        remaining = max(0, 100 - wip_completion_pct)
        # Time pressure: more remaining + less time = higher risk
        pressure = remaining / (hours_to_pickup * 4 + 1)   # normalize to ~0-1
        score = min(1.0, pressure)

    return FactorResult(
        name="WIP Completion vs Time",
        category="MES",
        risk_type="RESCHEDULE",
        raw_value=wip_completion_pct,
        normalized_score=round(score, 4),
        weight=0.15,
        description=(
            f"WIP {wip_completion_pct:.1f}% complete with "
            f"{hours_to_pickup:.1f}h until pickup"
        ),
        recommendation=(
            "Urgent: production may not complete before pickup window"
            if score > 0.60 else "WIP timeline acceptable"
        ),
    )


def factor_material_availability(material_availability_pct: float) -> FactorResult:
    """
    % of required materials/components on hand.
    Material shortfalls delay production and can cause reschedule or cancellation.
    """
    if material_availability_pct >= 95:
        score = 0.0
    elif material_availability_pct >= 85:
        score = (95 - material_availability_pct) / 10 * 0.25
    elif material_availability_pct >= 70:
        score = 0.25 + (85 - material_availability_pct) / 15 * 0.45
    else:
        score = min(1.0, 0.70 + (70 - material_availability_pct) / 70 * 0.30)

    return FactorResult(
        name="Material Availability",
        category="MES",
        risk_type="BOTH",
        raw_value=material_availability_pct,
        normalized_score=round(score, 4),
        weight=0.10,
        description=f"Material availability: {material_availability_pct:.1f}% of required components",
        recommendation=(
            "Initiate emergency procurement or partial-load contingency plan"
            if score > 0.45 else "Material supply adequate"
        ),
    )


def factor_quality_hold(quality_hold_active: bool, first_pass_yield_pct: float) -> FactorResult:
    """
    Active quality hold or low first-pass yield increases cancellation risk.
    """
    if quality_hold_active:
        score = 0.90
        description = f"ACTIVE quality hold on production; FPY: {first_pass_yield_pct:.1f}%"
        recommendation = "Escalate immediately — shipment cannot proceed until quality hold cleared"
    elif first_pass_yield_pct < 80:
        score = 0.55
        description = f"No active hold but low FPY: {first_pass_yield_pct:.1f}%"
        recommendation = "Monitor closely — low yield may generate a hold before pickup"
    elif first_pass_yield_pct < 90:
        score = 0.20
        description = f"FPY slightly below target: {first_pass_yield_pct:.1f}%"
        recommendation = "Watch for quality trend deterioration"
    else:
        score = 0.0
        description = f"Quality status normal; FPY: {first_pass_yield_pct:.1f}%"
        recommendation = "No action needed"

    return FactorResult(
        name="Quality Hold / First-Pass Yield",
        category="MES",
        risk_type="CANCELLATION",
        raw_value=first_pass_yield_pct,
        normalized_score=round(score, 4),
        weight=0.10,
        description=description,
        recommendation=recommendation,
    )


def factor_staffing(staffing_level_pct: float) -> FactorResult:
    """
    Actual staffing vs planned headcount.
    Understaffing slows production and risks schedule adherence.
    """
    if staffing_level_pct >= 90:
        score = 0.0
    elif staffing_level_pct >= 75:
        score = (90 - staffing_level_pct) / 15 * 0.30
    elif staffing_level_pct >= 60:
        score = 0.30 + (75 - staffing_level_pct) / 15 * 0.40
    else:
        score = min(1.0, 0.70 + (60 - staffing_level_pct) / 60 * 0.30)

    return FactorResult(
        name="Staffing Level",
        category="MES",
        risk_type="RESCHEDULE",
        raw_value=staffing_level_pct,
        normalized_score=round(score, 4),
        weight=0.05,
        description=f"Production staffing at {staffing_level_pct:.1f}% of plan",
        recommendation=(
            "Consider overtime authorization or temporary labor to maintain schedule"
            if score > 0.30 else "Staffing adequate"
        ),
    )
