"""
Risk Scorer
-----------
Aggregates individual factor scores into:
  - cancellation_risk_score  (0.0 – 1.0)
  - reschedule_risk_score    (0.0 – 1.0)
  - overall_risk_score       (0.0 – 1.0)
  - risk_level               (LOW | MEDIUM | HIGH | CRITICAL)

Scoring methodology:
  Each factor contributes a weighted score to either the cancellation bucket,
  the reschedule bucket, or both.  Final scores are the weighted sums of their
  respective factor contributions, normalised to the total weight allocated
  to each bucket.
"""
from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Dict, Any, Optional

from .factors import (
    FactorResult,
    factor_shipper_cancel_history,
    factor_shipper_reschedule_history,
    factor_lead_time,
    factor_order_modifications,
    factor_lane_reliability,
    factor_carrier_acceptance,
    factor_schedule_adherence,
    factor_oee,
    factor_wip_completion,
    factor_material_availability,
    factor_quality_hold,
    factor_staffing,
)


@dataclass
class RiskAssessment:
    order_number: str
    assessed_at: datetime
    cancellation_risk_score: float        # 0.0 – 1.0
    reschedule_risk_score: float          # 0.0 – 1.0
    overall_risk_score: float             # 0.0 – 1.0
    risk_level: str                       # LOW | MEDIUM | HIGH | CRITICAL
    factors: List[FactorResult] = field(default_factory=list)
    top_drivers: List[str] = field(default_factory=list)   # top 3 factor names
    summary: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "order_number": self.order_number,
            "assessed_at": self.assessed_at.isoformat(),
            "cancellation_risk_score": self.cancellation_risk_score,
            "reschedule_risk_score": self.reschedule_risk_score,
            "overall_risk_score": self.overall_risk_score,
            "risk_level": self.risk_level,
            "risk_percentage": round(self.overall_risk_score * 100, 1),
            "top_drivers": self.top_drivers,
            "summary": self.summary,
            "factors": [
                {
                    "name": f.name,
                    "category": f.category,
                    "risk_type": f.risk_type,
                    "raw_value": f.raw_value,
                    "normalized_score": f.normalized_score,
                    "weight": f.weight,
                    "weighted_contribution": round(f.weighted_contribution, 4),
                    "score_pct": round(f.normalized_score * 100, 1),
                    "description": f.description,
                    "recommendation": f.recommendation,
                }
                for f in self.factors
            ],
        }


def _risk_level_from_score(score: float) -> str:
    if score < 0.25:
        return "LOW"
    elif score < 0.50:
        return "MEDIUM"
    elif score < 0.75:
        return "HIGH"
    else:
        return "CRITICAL"


def _weighted_average(factors: List[FactorResult], risk_types: List[str]) -> float:
    """Compute weighted average score for factors matching the given risk_types."""
    total_weight = 0.0
    weighted_sum = 0.0
    for f in factors:
        if f.risk_type in risk_types:
            weighted_sum += f.weighted_contribution
            total_weight += f.weight
    if total_weight == 0:
        return 0.0
    return min(1.0, weighted_sum / total_weight)


def assess_risk(
    order: Dict[str, Any],
    mes_snapshot: Optional[Dict[str, Any]] = None,
) -> RiskAssessment:
    """
    Compute a full risk assessment for a truck order.

    Parameters
    ----------
    order       : normalised order dict from OracleTMSConnector.get_open_orders()
    mes_snapshot: normalised production snapshot from RockwellMESConnector.get_production_status()
    """
    from datetime import datetime
    from dateutil import parser as dtparser

    pickup_dt = dtparser.parse(order["pickup_appointment"])
    now = datetime.utcnow()
    hours_to_pickup = max((pickup_dt - now).total_seconds() / 3600.0, 0.1)

    # ------------------------------------------------------------------
    # Compute individual factors
    # ------------------------------------------------------------------
    factors: List[FactorResult] = []

    # TMS factors
    factors.append(factor_shipper_cancel_history(order.get("shipper_cancel_rate_90d", 0.05)))
    factors.append(factor_shipper_reschedule_history(order.get("shipper_reschedule_rate_90d", 0.10)))
    factors.append(factor_lead_time(order.get("tender_lead_time_hours", 72.0)))
    factors.append(factor_order_modifications(order.get("modification_count", 0)))
    factors.append(factor_lane_reliability(order.get("lane_on_time_rate", 0.90)))
    factors.append(factor_carrier_acceptance(order.get("carrier_acceptance_rate", 0.95)))

    # MES factors (if snapshot available)
    if mes_snapshot:
        factors.append(factor_schedule_adherence(mes_snapshot.get("schedule_adherence_pct", 100.0)))
        factors.append(factor_oee(mes_snapshot.get("oee_score", 85.0)))
        factors.append(factor_wip_completion(
            mes_snapshot.get("wip_completion_pct", 100.0),
            hours_to_pickup,
        ))
        factors.append(factor_material_availability(mes_snapshot.get("material_availability_pct", 100.0)))
        factors.append(factor_quality_hold(
            mes_snapshot.get("quality_hold_active", False),
            mes_snapshot.get("first_pass_yield_pct", 95.0),
        ))
        factors.append(factor_staffing(mes_snapshot.get("staffing_level_pct", 100.0)))

    # ------------------------------------------------------------------
    # Aggregate scores
    # ------------------------------------------------------------------
    # Cancellation: factors with risk_type in {CANCELLATION, BOTH}
    # Reschedule:   factors with risk_type in {RESCHEDULE, BOTH}
    cancel_factors  = [f for f in factors if f.risk_type in ("CANCELLATION", "BOTH")]
    reschedule_factors = [f for f in factors if f.risk_type in ("RESCHEDULE", "BOTH")]

    # Weighted sum normalised by assigned weights
    def _score_bucket(bucket_factors: List[FactorResult]) -> float:
        total_w = sum(f.weight for f in bucket_factors)
        if total_w == 0:
            return 0.0
        return min(1.0, sum(f.weighted_contribution for f in bucket_factors) / total_w)

    cancellation_score = _score_bucket(cancel_factors)
    reschedule_score   = _score_bucket(reschedule_factors)

    # Overall = weighted blend: cancel (55%) + reschedule (45%)
    overall_score = cancellation_score * 0.55 + reschedule_score * 0.45
    overall_score = min(1.0, overall_score)

    risk_level = _risk_level_from_score(overall_score)

    # ------------------------------------------------------------------
    # Top risk drivers  (by weighted contribution, descending)
    # ------------------------------------------------------------------
    sorted_factors = sorted(factors, key=lambda f: f.weighted_contribution, reverse=True)
    top_drivers = [f.name for f in sorted_factors[:3]]

    # ------------------------------------------------------------------
    # Human-readable summary
    # ------------------------------------------------------------------
    pct = round(overall_score * 100, 0)
    summary_parts = [
        f"Overall risk: {risk_level} ({pct:.0f}%).",
        f"Cancellation probability: {cancellation_score:.1%}.",
        f"Reschedule probability: {reschedule_score:.1%}.",
    ]
    if top_drivers:
        summary_parts.append(f"Top risk drivers: {', '.join(top_drivers)}.")
    if sorted_factors and sorted_factors[0].recommendation:
        summary_parts.append(f"Recommended action: {sorted_factors[0].recommendation}")

    return RiskAssessment(
        order_number=order["order_number"],
        assessed_at=now,
        cancellation_risk_score=round(cancellation_score, 4),
        reschedule_risk_score=round(reschedule_score, 4),
        overall_risk_score=round(overall_score, 4),
        risk_level=risk_level,
        factors=factors,
        top_drivers=top_drivers,
        summary=" ".join(summary_parts),
    )
