"""
Rockwell MES Connector
-----------------------
Simulates integration with Rockwell Automation's FactoryTalk MES system.
In production this would use Rockwell's REST API, OPC-UA, or database views.

Key data extracted:
  - Production schedule adherence (actual vs planned output)
  - OEE (Overall Equipment Effectiveness) scores
  - Equipment downtime and maintenance alerts
  - Material / inventory availability
  - Labor / staffing levels
  - Quality holds and first-pass yield
  - WIP completion percentage and estimated readiness time
"""
from datetime import datetime, timedelta
from typing import Dict, Any, List
import random
import math


class RockwellMESConnector:
    """
    Interface to Rockwell FactoryTalk MES for production status data.

    Production setup:
        mes = RockwellMESConnector(
            base_url="https://mes.plant.company.com/api",
            api_key=os.environ["ROCKWELL_MES_API_KEY"],
        )
    """

    def __init__(self, base_url: str = None, api_key: str = None, simulation_mode: bool = True):
        self.base_url = base_url
        self.api_key = api_key
        self.simulation_mode = simulation_mode

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get_production_status(self, order_number: str, pickup_dt: datetime) -> Dict[str, Any]:
        """
        Return current production status for the goods tied to a truck order.
        pickup_dt is used to compute how much time is left to finish production.
        """
        if self.simulation_mode:
            return self._simulate_production_status(order_number, pickup_dt)
        # TODO: GET /productionOrders?shipmentRef={order_number}
        raise NotImplementedError("Rockwell MES live API not configured")

    def get_equipment_health(self, facility: str) -> Dict[str, Any]:
        """
        Return OEE and active alerts for production equipment at a facility.
        """
        if self.simulation_mode:
            return self._simulate_equipment_health(facility)
        raise NotImplementedError("Rockwell MES live API not configured")

    def get_material_availability(self, order_number: str) -> Dict[str, Any]:
        """
        Return material and inventory status for an order's required components.
        """
        if self.simulation_mode:
            return self._simulate_material_availability(order_number)
        raise NotImplementedError("Rockwell MES live API not configured")

    def get_system_status(self) -> Dict[str, Any]:
        return {
            "system": "Rockwell FactoryTalk MES",
            "version": "14.01",
            "status": "CONNECTED" if self.simulation_mode else "DISCONNECTED",
            "simulation_mode": self.simulation_mode,
            "last_checked": datetime.utcnow().isoformat(),
        }

    # ------------------------------------------------------------------
    # Simulation helpers
    # ------------------------------------------------------------------

    def _simulate_production_status(self, order_number: str, pickup_dt: datetime) -> Dict[str, Any]:
        """
        Generate a realistic MES snapshot.  Uses the order number as a seed so
        results are deterministic per order but vary across orders.
        """
        seed = sum(ord(c) for c in order_number)
        rng = random.Random(seed)
        now = datetime.utcnow()
        hours_to_pickup = max((pickup_dt - now).total_seconds() / 3600.0, 0.1)

        # --- Schedule adherence ---
        planned_qty = rng.uniform(800, 5000)
        # Orders due soon tend to show more variance
        variance = rng.gauss(0, 0.12) - (0.05 if hours_to_pickup < 12 else 0)
        schedule_adherence = max(0.45, min(1.10, 1.0 + variance))
        actual_qty = planned_qty * schedule_adherence

        # --- OEE ---
        oee = rng.uniform(55, 95)
        # Penalize if behind schedule
        if schedule_adherence < 0.80:
            oee = max(oee - rng.uniform(10, 20), 30)
        equipment_downtime = max(0, rng.gauss(0.5, 1.2)) if oee < 75 else 0.0
        maintenance_alerts = rng.randint(0, 3) if oee < 70 else 0

        # --- WIP completion ---
        # Ideally WIP should be near 100% before pickup
        ideal_wip = min(100, (1 - hours_to_pickup / 72) * 100 + rng.uniform(-10, 10))
        wip_completion = max(10, min(100, ideal_wip))
        # Hours needed to complete remaining WIP
        remaining_pct = max(0, 100 - wip_completion) / 100
        production_rate = actual_qty / max(1, (72 - hours_to_pickup))  # units/hr
        hours_to_ready = (remaining_pct * planned_qty) / max(1, production_rate) if remaining_pct > 0 else 0

        # --- Material availability ---
        material_avail = rng.uniform(0.70, 1.0)
        inventory_days = rng.uniform(0.5, 14.0)

        # --- Labor ---
        staffing = rng.uniform(0.75, 1.05)

        # --- Quality ---
        quality_hold = rng.random() < 0.08   # 8% chance of active quality hold
        fpq = rng.uniform(85, 99) if not quality_hold else rng.uniform(60, 85)

        return {
            "order_reference": order_number,
            "captured_at": now.isoformat(),
            "hours_to_pickup": round(hours_to_pickup, 2),
            # Schedule
            "planned_quantity": round(planned_qty, 0),
            "actual_quantity": round(actual_qty, 0),
            "schedule_adherence_pct": round(schedule_adherence * 100, 1),
            # Equipment / OEE
            "oee_score": round(oee, 1),
            "equipment_downtime_hours": round(equipment_downtime, 2),
            "active_maintenance_alerts": maintenance_alerts,
            # Material
            "material_availability_pct": round(material_avail * 100, 1),
            "inventory_days_on_hand": round(inventory_days, 1),
            # Labor
            "staffing_level_pct": round(staffing * 100, 1),
            # Quality
            "quality_hold_active": quality_hold,
            "first_pass_yield_pct": round(fpq, 1),
            # WIP
            "wip_completion_pct": round(wip_completion, 1),
            "hours_to_ready": round(max(0, hours_to_ready), 2),
        }

    def _simulate_equipment_health(self, facility: str) -> Dict[str, Any]:
        seed = sum(ord(c) for c in facility)
        rng = random.Random(seed + 1)
        return {
            "facility": facility,
            "overall_oee": round(rng.uniform(60, 92), 1),
            "active_alerts": rng.randint(0, 5),
            "lines_down": rng.randint(0, 2),
            "planned_maintenance_hours_this_week": round(rng.uniform(0, 16), 1),
            "captured_at": datetime.utcnow().isoformat(),
        }

    def _simulate_material_availability(self, order_number: str) -> Dict[str, Any]:
        seed = sum(ord(c) for c in order_number) + 7
        rng = random.Random(seed)
        shortfall_items = rng.randint(0, 3)
        return {
            "order_reference": order_number,
            "total_line_items": rng.randint(5, 25),
            "fully_available_items": rng.randint(3, 22),
            "shortfall_items": shortfall_items,
            "critical_shortfall": shortfall_items > 1,
            "material_availability_pct": round(rng.uniform(75, 100), 1),
            "captured_at": datetime.utcnow().isoformat(),
        }
