"""
Risk Factor Calculators
-----------------------
Each function returns a FactorResult with TWO independent weights:

  cancel_weight     — how much this factor contributes to cancellation likelihood
  reschedule_weight — how much this factor contributes to reschedule likelihood

Setting one weight to 0 means the factor does not influence that outcome.
The scorer normalises each bucket independently, so weights are relative
within their bucket, not global sums.

Cancellation  = the truck order is called off entirely by the shipper or carrier.
Reschedule    = the pickup/delivery appointment is pushed to a different date/time.

Design rationale for dual weights
----------------------------------
  TMS factors drive CANCELLATION:
    Shipper cancel history, carrier acceptance rate, quality holds.

  MES / production factors drive RESCHEDULE:
    Production behind plan, WIP not complete, equipment downtime.

  Some factors drive BOTH but at different magnitudes:
    Short lead time, material shortage, order instability (modifications).
"""
from dataclasses import dataclass
from typing import Optional


@dataclass
class FactorResult:
    name: str
    category: str               # TMS | MES | CARRIER | LANE
    raw_value: float
    normalized_score: float     # 0.0 – 1.0  (factor severity)
    cancel_weight: float        # relative importance in cancellation bucket
    reschedule_weight: float    # relative importance in reschedule bucket
    description: str
    recommendation: str

    # ---- derived ----

    @property
    def risk_type(self) -> str:
        """Display label indicating which outcome(s) this factor influences."""
        if self.cancel_weight > 0 and self.reschedule_weight > 0:
            return "BOTH"
        if self.cancel_weight > 0:
            return "CANCELLATION"
        return "RESCHEDULE"

    @property
    def cancel_contribution(self) -> float:
        return round(self.normalized_score * self.cancel_weight, 5)

    @property
    def reschedule_contribution(self) -> float:
        return round(self.normalized_score * self.reschedule_weight, 5)

    # kept for backward-compat with any code that still reads .weight
    @property
    def weight(self) -> float:
        return max(self.cancel_weight, self.reschedule_weight)

    @property
    def weighted_contribution(self) -> float:
        return round(self.normalized_score * self.weight, 5)


# ============================================================
# TMS / ERP Risk Factors
# ============================================================

def factor_shipper_cancel_history(cancel_rate_90d: float) -> FactorResult:
    """
    90-day shipper cancellation rate from Oracle TMS.
    Strong, direct predictor of cancellation.
    Benchmarks: <2% excellent · 2–8% normal · 8–15% elevated · >15% high
    """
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
        raw_value=cancel_rate_90d,
        normalized_score=round(score, 4),
        cancel_weight=0.25,       # strongest cancellation predictor
        reschedule_weight=0.04,   # minor; a cancellation-prone shipper sometimes reschedules instead
        description=f"Shipper 90-day cancellation rate: {cancel_rate_90d:.1%}",
        recommendation=(
            "Review shipper reliability program; consider requiring advance deposit"
            if score > 0.50 else "Monitor — no immediate action required"
        ),
    )


def factor_shipper_reschedule_history(reschedule_rate_90d: float) -> FactorResult:
    """
    90-day shipper reschedule rate from Oracle TMS.
    Strong, direct predictor of appointment reschedule.
    Benchmarks: <5% excellent · 5–15% normal · 15–25% elevated · >25% high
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
        raw_value=reschedule_rate_90d,
        normalized_score=round(score, 4),
        cancel_weight=0.04,       # minor; chronic reschedulers occasionally cancel
        reschedule_weight=0.25,   # strongest reschedule predictor
        description=f"Shipper 90-day reschedule rate: {reschedule_rate_90d:.1%}",
        recommendation=(
            "Establish flexible appointment windows and a contingency carrier"
            if score > 0.40 else "Standard monitoring"
        ),
    )


def factor_lead_time(tender_lead_time_hours: float) -> FactorResult:
    """
    Hours between order tender and pickup appointment.
    Very short lead time elevates both outcomes: too little time to confirm
    production readiness (reschedule) or carrier capacity (cancel).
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
        raw_value=tender_lead_time_hours,
        normalized_score=round(score, 4),
        cancel_weight=0.12,      # short lead → carrier may reject → cancel
        reschedule_weight=0.14,  # short lead → production not ready → reschedule
        description=f"Tender lead time: {tender_lead_time_hours:.1f} hours before pickup",
        recommendation=(
            "Escalate to dispatcher — insufficient lead time for reliable execution"
            if score >= 0.60 else "Adequate lead time"
        ),
    )


def factor_order_modifications(modification_count: int) -> FactorResult:
    """
    Number of order modifications since creation.
    Each change signals instability; frequent changes often precede a reschedule,
    and high counts sometimes precede outright cancellation.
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
        raw_value=float(modification_count),
        normalized_score=round(score, 4),
        cancel_weight=0.08,      # instability occasionally ends in cancel
        reschedule_weight=0.14,  # modifications are stronger predictors of reschedule
        description=f"Order modified {modification_count} time(s) since creation",
        recommendation=(
            "Contact shipper to lock down final order details"
            if score >= 0.40 else "No action needed"
        ),
    )


def factor_lane_reliability(lane_on_time_rate: float) -> FactorResult:
    """
    Historical on-time delivery rate for this origin→destination lane.
    Unreliable lanes cause delivery delays (reschedule) far more often than cancels.
    """
    score = max(0.0, min(1.0, (1.0 - lane_on_time_rate) * 2.5))

    return FactorResult(
        name="Lane Reliability",
        category="LANE",
        raw_value=lane_on_time_rate,
        normalized_score=round(score, 4),
        cancel_weight=0.04,      # rarely triggers an outright cancel
        reschedule_weight=0.14,  # poor lane = likely delivery appointment slip
        description=f"Lane historical on-time rate: {lane_on_time_rate:.1%}",
        recommendation=(
            "Pad delivery appointment window; consider premium carrier on this lane"
            if score > 0.40 else "Lane performance acceptable"
        ),
    )


def factor_carrier_acceptance(carrier_acceptance_rate: float) -> FactorResult:
    """
    Carrier's historical tender acceptance rate.
    A carrier with low acceptance may refuse the load last-minute, forcing
    an emergency carrier search (reschedule) or full cancellation if none found.
    """
    score = max(0.0, min(1.0, (1.0 - carrier_acceptance_rate) * 3.0))

    return FactorResult(
        name="Carrier Acceptance Rate",
        category="CARRIER",
        raw_value=carrier_acceptance_rate,
        normalized_score=round(score, 4),
        cancel_weight=0.16,      # carrier drops load → order cancelled if no backup
        reschedule_weight=0.08,  # backup carrier found but later → reschedule
        description=f"Carrier historical acceptance rate: {carrier_acceptance_rate:.1%}",
        recommendation=(
            "Pre-assign a backup carrier; consider carrier score improvement program"
            if score > 0.30 else "Carrier reliability acceptable"
        ),
    )


# ============================================================
# MES / Production Risk Factors
# ============================================================

def factor_schedule_adherence(schedule_adherence_pct: float) -> FactorResult:
    """
    Actual production output as % of plan (from Rockwell MES).
    A plant running behind plan is the clearest driver of reschedule risk.
    Extreme shortfall (< 60% of plan) may force cancellation.
    """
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
        raw_value=schedule_adherence_pct,
        normalized_score=round(score, 4),
        cancel_weight=0.05,      # severe shortfall can make shipment unviable
        reschedule_weight=0.20,  # behind plan → push appointment
        description=f"Production at {schedule_adherence_pct:.1f}% of planned output",
        recommendation=(
            "Expedite production or proactively notify carrier of likely reschedule"
            if score > 0.50 else "Production on track"
        ),
    )


def factor_oee(oee_score: float) -> FactorResult:
    """
    Overall Equipment Effectiveness from Rockwell MES.
    Low OEE slows throughput and risks missing the production deadline.
    World-class = 85% · Typical = 60% · Poor < 50%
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
        raw_value=oee_score,
        normalized_score=round(score, 4),
        cancel_weight=0.04,      # equipment failure rarely cancels; shipper usually reschedules
        reschedule_weight=0.12,  # low OEE → throughput drops → reschedule
        description=f"OEE: {oee_score:.1f}% (world-class benchmark: 85%)",
        recommendation=(
            "Review maintenance schedule; consider routing to alternate production line"
            if score > 0.40 else "Equipment performance adequate"
        ),
    )


def factor_wip_completion(wip_completion_pct: float, hours_to_pickup: float) -> FactorResult:
    """
    WIP completion vs time remaining until pickup.
    If production is far from finished with little time left, a reschedule
    is nearly certain.  An outright cancel is rare unless goods are perishable
    or the window is entirely missed.
    """
    if hours_to_pickup <= 0:
        score = 1.0 if wip_completion_pct < 100 else 0.0
    else:
        remaining = max(0, 100 - wip_completion_pct)
        pressure = remaining / (hours_to_pickup * 4 + 1)
        score = min(1.0, pressure)

    return FactorResult(
        name="WIP Completion vs Time",
        category="MES",
        raw_value=wip_completion_pct,
        normalized_score=round(score, 4),
        cancel_weight=0.04,      # extreme case: missed window → order cancelled
        reschedule_weight=0.18,  # primary reschedule driver from MES
        description=(
            f"WIP {wip_completion_pct:.1f}% complete with "
            f"{hours_to_pickup:.1f}h until pickup"
        ),
        recommendation=(
            "URGENT: production will not complete before pickup window — reschedule now"
            if score > 0.60 else "WIP timeline acceptable"
        ),
    )


def factor_material_availability(material_availability_pct: float) -> FactorResult:
    """
    % of required materials / components confirmed on hand (Rockwell MES).
    A critical shortfall blocks production entirely → cancel.
    A partial shortfall delays production → reschedule.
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
        raw_value=material_availability_pct,
        normalized_score=round(score, 4),
        cancel_weight=0.11,      # critical shortage → can't produce → cancel
        reschedule_weight=0.09,  # partial shortage → delay production → reschedule
        description=f"Material availability: {material_availability_pct:.1f}% of required components on hand",
        recommendation=(
            "Initiate emergency procurement or activate partial-load contingency plan"
            if score > 0.45 else "Material supply adequate"
        ),
    )


def factor_quality_hold(quality_hold_active: bool, first_pass_yield_pct: float) -> FactorResult:
    """
    Active quality hold or declining first-pass yield (Rockwell MES).
    An active hold blocks shipment entirely — the most direct cancel signal from
    MES.  Low FPY without an active hold is more likely to cause a reschedule
    while quality is investigated.
    """
    if quality_hold_active:
        score = 0.90
        description = f"ACTIVE quality hold on production batch; FPY: {first_pass_yield_pct:.1f}%"
        recommendation = "Escalate immediately — shipment blocked until hold is released by QA"
    elif first_pass_yield_pct < 80:
        score = 0.55
        description = f"No active hold but critically low FPY: {first_pass_yield_pct:.1f}%"
        recommendation = "QA review required — hold likely before pickup; notify carrier"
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
        raw_value=first_pass_yield_pct,
        normalized_score=round(score, 4),
        cancel_weight=0.20,      # active hold → shipment blocked → cancel
        reschedule_weight=0.08,  # low FPY trend → reschedule while QA investigates
        description=description,
        recommendation=recommendation,
    )


def factor_staffing(staffing_level_pct: float) -> FactorResult:
    """
    Actual production headcount as % of plan (Rockwell MES).
    Understaffing slows throughput, increasing the chance of missing the
    production-ready deadline and needing a reschedule.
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
        raw_value=staffing_level_pct,
        normalized_score=round(score, 4),
        cancel_weight=0.02,      # rarely cancels; staffing issues are manageable
        reschedule_weight=0.08,  # understaffing → slower throughput → reschedule
        description=f"Production staffing at {staffing_level_pct:.1f}% of planned headcount",
        recommendation=(
            "Authorize overtime or temporary labour to maintain production schedule"
            if score > 0.30 else "Staffing adequate"
        ),
    )
