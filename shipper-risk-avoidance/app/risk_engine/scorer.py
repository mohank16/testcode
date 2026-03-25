"""
Risk Scorer
-----------
Computes two fully independent likelihood scores per truck order:

  cancellation_risk_score  — probability the truck order is cancelled (0.0–1.0)
  reschedule_risk_score    — probability the pickup/delivery appointment is
                             rescheduled to a different date/time (0.0–1.0)

Scoring methodology
-------------------
Each factor declares two weights: cancel_weight and reschedule_weight.
The scorer runs two independent weighted-average computations:

  P(cancel)     = Σ(factor.normalized_score × factor.cancel_weight)
                  ─────────────────────────────────────────────────
                           Σ(factor.cancel_weight)

  P(reschedule) = Σ(factor.normalized_score × factor.reschedule_weight)
                  ───────────────────────────────────────────────────────
                           Σ(factor.reschedule_weight)

Overall risk is the higher of the two (an order is at risk if *either* outcome
is likely).  Both outcomes can be HIGH simultaneously — e.g., a shipper with
chronic reschedules AND a plant with an active quality hold.

Risk levels (per outcome and overall)
--------------------------------------
  < 25%   LOW
  25–50%  MEDIUM
  50–75%  HIGH
  ≥ 75%   CRITICAL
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


def _level(score: float) -> str:
    if score < 0.25:
        return "LOW"
    elif score < 0.50:
        return "MEDIUM"
    elif score < 0.75:
        return "HIGH"
    else:
        return "CRITICAL"


def _level_rank(level: str) -> int:
    return {"LOW": 0, "MEDIUM": 1, "HIGH": 2, "CRITICAL": 3}.get(level, 0)


def _bucket_score(factors: List[FactorResult], use_cancel: bool) -> float:
    """
    Weighted average of factor scores using either cancel or reschedule weights.
    Returns 0.0 if no factors have weight in this bucket.
    """
    total_w = sum(f.cancel_weight if use_cancel else f.reschedule_weight for f in factors)
    if total_w == 0:
        return 0.0
    weighted_sum = sum(
        f.normalized_score * (f.cancel_weight if use_cancel else f.reschedule_weight)
        for f in factors
    )
    return min(1.0, weighted_sum / total_w)


@dataclass
class RiskAssessment:
    order_number: str
    assessed_at: datetime

    # ---- Per-outcome scores and levels ----
    cancellation_risk_score: float     # 0.0–1.0  P(cancel)
    cancellation_risk_level: str       # LOW | MEDIUM | HIGH | CRITICAL
    reschedule_risk_score: float       # 0.0–1.0  P(reschedule)
    reschedule_risk_level: str

    # ---- Overall (worst of the two) ----
    overall_risk_score: float
    risk_level: str

    # ---- Factor detail ----
    factors: List[FactorResult] = field(default_factory=list)

    # Top 3 drivers per outcome
    top_cancel_drivers: List[str] = field(default_factory=list)
    top_reschedule_drivers: List[str] = field(default_factory=list)

    cancel_summary: str = ""
    reschedule_summary: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "order_number": self.order_number,
            "assessed_at": self.assessed_at.isoformat(),

            "cancellation_risk_score": self.cancellation_risk_score,
            "cancellation_risk_pct":   round(self.cancellation_risk_score * 100, 1),
            "cancellation_risk_level": self.cancellation_risk_level,

            "reschedule_risk_score": self.reschedule_risk_score,
            "reschedule_risk_pct":   round(self.reschedule_risk_score * 100, 1),
            "reschedule_risk_level": self.reschedule_risk_level,

            "overall_risk_score":  self.overall_risk_score,
            "overall_risk_pct":    round(self.overall_risk_score * 100, 1),
            "risk_level":          self.risk_level,

            "top_cancel_drivers":     self.top_cancel_drivers,
            "top_reschedule_drivers": self.top_reschedule_drivers,
            "cancel_summary":         self.cancel_summary,
            "reschedule_summary":     self.reschedule_summary,

            "factors": [
                {
                    "name":                   f.name,
                    "category":               f.category,
                    "risk_type":              f.risk_type,
                    "raw_value":              f.raw_value,
                    "normalized_score":       f.normalized_score,
                    "score_pct":              round(f.normalized_score * 100, 1),
                    "cancel_weight":          f.cancel_weight,
                    "reschedule_weight":      f.reschedule_weight,
                    "cancel_contribution":    f.cancel_contribution,
                    "reschedule_contribution":f.reschedule_contribution,
                    "description":            f.description,
                    "recommendation":         f.recommendation,
                }
                for f in self.factors
            ],
        }


def assess_risk(
    order: Dict[str, Any],
    mes_snapshot: Optional[Dict[str, Any]] = None,
) -> "RiskAssessment":
    """
    Compute fully independent cancellation and reschedule likelihood scores.

    Parameters
    ----------
    order        : normalised order dict (from OracleTMSConnector.get_open_orders())
    mes_snapshot : production snapshot   (from RockwellMESConnector.get_production_status())
    """
    from dateutil import parser as dtparser

    pickup_dt = dtparser.parse(order["pickup_appointment"])
    now = datetime.utcnow()
    hours_to_pickup = max((pickup_dt - now).total_seconds() / 3600.0, 0.1)

    # ------------------------------------------------------------------
    # 1. Compute individual factor scores
    # ------------------------------------------------------------------
    factors: List[FactorResult] = []

    # TMS / ERP factors
    factors.append(factor_shipper_cancel_history(order.get("shipper_cancel_rate_90d", 0.05)))
    factors.append(factor_shipper_reschedule_history(order.get("shipper_reschedule_rate_90d", 0.10)))
    factors.append(factor_lead_time(order.get("tender_lead_time_hours", 72.0)))
    factors.append(factor_order_modifications(order.get("modification_count", 0)))
    factors.append(factor_lane_reliability(order.get("lane_on_time_rate", 0.90)))
    factors.append(factor_carrier_acceptance(order.get("carrier_acceptance_rate", 0.95)))

    # MES / production factors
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
    # 2. Independent bucket scoring
    # ------------------------------------------------------------------
    cancel_score     = _bucket_score(factors, use_cancel=True)
    reschedule_score = _bucket_score(factors, use_cancel=False)

    cancel_level     = _level(cancel_score)
    reschedule_level = _level(reschedule_score)

    # Overall = whichever outcome is more likely (worst case drives action)
    overall_score = max(cancel_score, reschedule_score)
    overall_level = _level(overall_score)

    # ------------------------------------------------------------------
    # 3. Top drivers per outcome (sorted by their bucket contribution)
    # ------------------------------------------------------------------
    cancel_sorted     = sorted(factors, key=lambda f: f.cancel_contribution, reverse=True)
    reschedule_sorted = sorted(factors, key=lambda f: f.reschedule_contribution, reverse=True)

    top_cancel_drivers     = [f.name for f in cancel_sorted[:3] if f.cancel_weight > 0]
    top_reschedule_drivers = [f.name for f in reschedule_sorted[:3] if f.reschedule_weight > 0]

    # ------------------------------------------------------------------
    # 4. Human-readable summaries per outcome
    # ------------------------------------------------------------------
    def _fmt(level: str, pct: float) -> str:
        return f"{level} ({pct:.0f}%)"

    cancel_summary_parts = [
        f"Cancellation likelihood: {_fmt(cancel_level, cancel_score * 100)}.",
    ]
    if top_cancel_drivers:
        cancel_summary_parts.append(f"Key drivers: {', '.join(top_cancel_drivers)}.")
    top_cancel_factor = cancel_sorted[0] if cancel_sorted and cancel_sorted[0].cancel_weight > 0 else None
    if top_cancel_factor and cancel_score >= 0.25:
        cancel_summary_parts.append(f"Action: {top_cancel_factor.recommendation}")

    reschedule_summary_parts = [
        f"Reschedule likelihood: {_fmt(reschedule_level, reschedule_score * 100)}.",
    ]
    if top_reschedule_drivers:
        reschedule_summary_parts.append(f"Key drivers: {', '.join(top_reschedule_drivers)}.")
    top_reschedule_factor = reschedule_sorted[0] if reschedule_sorted and reschedule_sorted[0].reschedule_weight > 0 else None
    if top_reschedule_factor and reschedule_score >= 0.25:
        reschedule_summary_parts.append(f"Action: {top_reschedule_factor.recommendation}")

    return RiskAssessment(
        order_number=order["order_number"],
        assessed_at=now,
        cancellation_risk_score=round(cancel_score, 4),
        cancellation_risk_level=cancel_level,
        reschedule_risk_score=round(reschedule_score, 4),
        reschedule_risk_level=reschedule_level,
        overall_risk_score=round(overall_score, 4),
        risk_level=overall_level,
        factors=factors,
        top_cancel_drivers=top_cancel_drivers,
        top_reschedule_drivers=top_reschedule_drivers,
        cancel_summary=" ".join(cancel_summary_parts),
        reschedule_summary=" ".join(reschedule_summary_parts),
    )
