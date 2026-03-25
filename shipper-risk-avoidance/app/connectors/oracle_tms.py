"""
Oracle TMS Connector
--------------------
Simulates integration with Oracle Transportation Management System.
In production this would connect to Oracle TMS REST API or database views.

Key data extracted:
  - Truck orders / load tenders
  - Shipper cancel/reschedule history (90-day rolling)
  - Lane performance metrics
  - Carrier acceptance rates
  - Order modification history
"""
from datetime import datetime, timedelta
from typing import List, Dict, Any
import random


# ---------------------------------------------------------------------------
# Simulated Oracle TMS data store
# In production: replace with Oracle TMS REST API calls or DB queries
# ---------------------------------------------------------------------------

_SHIPPERS = [
    {"id": "SHP-001", "name": "Acme Manufacturing Co.", "cancel_rate": 0.04, "reschedule_rate": 0.08},
    {"id": "SHP-002", "name": "Global Auto Parts Ltd.", "cancel_rate": 0.12, "reschedule_rate": 0.18},
    {"id": "SHP-003", "name": "FastFresh Foods Inc.",   "cancel_rate": 0.02, "reschedule_rate": 0.05},
    {"id": "SHP-004", "name": "ChemTech Solutions",     "cancel_rate": 0.09, "reschedule_rate": 0.22},
    {"id": "SHP-005", "name": "BuildRight Supplies",    "cancel_rate": 0.15, "reschedule_rate": 0.30},
]

_CARRIERS = [
    {"id": "CAR-001", "name": "Swift Logistics",        "acceptance_rate": 0.97},
    {"id": "CAR-002", "name": "Horizon Freight",        "acceptance_rate": 0.88},
    {"id": "CAR-003", "name": "PeakHaul Transport",     "acceptance_rate": 0.72},
    {"id": "CAR-004", "name": "CrossCountry Carriers",  "acceptance_rate": 0.94},
    {"id": "CAR-005", "name": "NightOwl Trucking",      "acceptance_rate": 0.65},
]

_LANES = [
    {"origin": "Detroit, MI",     "destination": "Chicago, IL",      "on_time_rate": 0.93},
    {"origin": "Houston, TX",     "destination": "Dallas, TX",       "on_time_rate": 0.88},
    {"origin": "Los Angeles, CA", "destination": "Phoenix, AZ",      "on_time_rate": 0.78},
    {"origin": "Atlanta, GA",     "destination": "Nashville, TN",    "on_time_rate": 0.91},
    {"origin": "Cleveland, OH",   "destination": "Pittsburgh, PA",   "on_time_rate": 0.85},
    {"origin": "Memphis, TN",     "destination": "Louisville, KY",   "on_time_rate": 0.95},
    {"origin": "Seattle, WA",     "destination": "Portland, OR",     "on_time_rate": 0.80},
    {"origin": "Denver, CO",      "destination": "Salt Lake City, UT","on_time_rate": 0.72},
]

_EQUIPMENT_TYPES = ["DRY_VAN", "REEFER", "FLATBED", "TANKER", "INTERMODAL"]
_COMMODITIES = [
    "Automotive Parts", "Packaged Food", "Chemicals", "Building Materials",
    "Electronics", "Retail Goods", "Industrial Equipment", "Raw Steel",
]


class OracleTMSConnector:
    """
    Interface to Oracle TMS for shipper order and performance data.

    Production setup:
        tms = OracleTMSConnector(base_url="https://tms.company.com/api/v2",
                                  api_key=os.environ["ORACLE_TMS_API_KEY"])
    """

    def __init__(self, base_url: str = None, api_key: str = None, simulation_mode: bool = True):
        self.base_url = base_url
        self.api_key = api_key
        self.simulation_mode = simulation_mode
        self._rng = random.Random(42)   # deterministic seed for demo data

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get_open_orders(self, horizon_hours: int = 168) -> List[Dict[str, Any]]:
        """
        Fetch all open truck orders with pickup within the next `horizon_hours`.
        Returns a list of normalized order dicts.
        """
        if self.simulation_mode:
            return self._simulate_open_orders(horizon_hours)
        # TODO: implement Oracle TMS REST API call
        # GET /transportationOrders?status=OPEN&pickupBefore={iso_date}
        raise NotImplementedError("Oracle TMS live API not configured")

    def get_shipper_performance(self, shipper_id: str) -> Dict[str, Any]:
        """
        Return 90-day rolling cancel/reschedule rates for a shipper.
        """
        if self.simulation_mode:
            return self._simulate_shipper_performance(shipper_id)
        raise NotImplementedError("Oracle TMS live API not configured")

    def get_lane_performance(self, origin: str, destination: str) -> Dict[str, Any]:
        """
        Return historical on-time performance for a lane.
        """
        if self.simulation_mode:
            return self._simulate_lane_performance(origin, destination)
        raise NotImplementedError("Oracle TMS live API not configured")

    def get_order_modifications(self, order_number: str) -> List[Dict[str, Any]]:
        """
        Return the modification history for an order (date, field changed, old/new value).
        """
        if self.simulation_mode:
            return self._simulate_order_modifications(order_number)
        raise NotImplementedError("Oracle TMS live API not configured")

    def get_system_status(self) -> Dict[str, Any]:
        return {
            "system": "Oracle TMS",
            "version": "23.4.1",
            "status": "CONNECTED" if self.simulation_mode else "DISCONNECTED",
            "simulation_mode": self.simulation_mode,
            "last_checked": datetime.utcnow().isoformat(),
        }

    # ------------------------------------------------------------------
    # Simulation helpers
    # ------------------------------------------------------------------

    def _simulate_open_orders(self, horizon_hours: int) -> List[Dict[str, Any]]:
        """Generate a realistic set of simulated open orders."""
        now = datetime.utcnow()
        orders = []
        order_seeds = [
            # (hours_until_pickup, shipper_idx, carrier_idx, lane_idx, mods, equip, commodity, weight)
            (4,   1, 4, 2, 3, "DRY_VAN",    "Automotive Parts",   42000),
            (8,   4, 2, 6, 2, "FLATBED",    "Raw Steel",          48000),
            (12,  0, 0, 0, 0, "DRY_VAN",    "Retail Goods",       35000),
            (18,  1, 1, 1, 1, "REEFER",     "Packaged Food",      38000),
            (24,  3, 2, 7, 4, "TANKER",     "Chemicals",          44000),
            (36,  2, 3, 3, 0, "REEFER",     "Packaged Food",      36000),
            (42,  0, 0, 4, 0, "DRY_VAN",    "Electronics",        28000),
            (48,  4, 4, 5, 2, "DRY_VAN",    "Building Materials", 40000),
            (60,  1, 1, 2, 1, "FLATBED",    "Industrial Equipment",52000),
            (72,  2, 0, 0, 0, "DRY_VAN",    "Retail Goods",       31000),
            (84,  3, 2, 1, 3, "TANKER",     "Chemicals",          46000),
            (96,  0, 3, 3, 0, "DRY_VAN",    "Automotive Parts",   39000),
            (108, 4, 4, 6, 5, "REEFER",     "Packaged Food",      34000),
            (120, 1, 1, 7, 1, "FLATBED",    "Raw Steel",          50000),
            (144, 2, 0, 4, 0, "INTERMODAL", "Electronics",        27000),
        ]

        for i, (hrs, s_idx, c_idx, l_idx, mods, equip, commodity, weight) in enumerate(order_seeds):
            if hrs > horizon_hours:
                continue
            shipper = _SHIPPERS[s_idx]
            carrier = _CARRIERS[c_idx]
            lane = _LANES[l_idx]
            pickup_dt = now + timedelta(hours=hrs)
            # Lead time: how many hours before pickup was the order tendered
            lead_time = max(hrs + self._rng.uniform(24, 96), 6)

            orders.append({
                "order_number": f"TMS-{2024000 + i + 1}",
                "status": "PENDING" if hrs < 24 else "CONFIRMED",
                "shipper_id": shipper["id"],
                "shipper_name": shipper["name"],
                "carrier_id": carrier["id"],
                "carrier_name": carrier["name"],
                "origin_facility": lane["origin"],
                "destination": lane["destination"],
                "equipment_type": equip,
                "commodity": commodity,
                "load_weight_lbs": float(weight),
                "load_volume_cbft": round(weight / 15.0, 1),
                "pickup_appointment": pickup_dt.isoformat(),
                "delivery_appointment": (pickup_dt + timedelta(hours=self._rng.uniform(6, 48))).isoformat(),
                "created_at": (pickup_dt - timedelta(hours=lead_time)).isoformat(),
                "last_modified_at": (now - timedelta(hours=self._rng.uniform(0, hrs))).isoformat(),
                # Performance metrics
                "shipper_cancel_rate_90d": shipper["cancel_rate"],
                "shipper_reschedule_rate_90d": shipper["reschedule_rate"],
                "lane_on_time_rate": lane["on_time_rate"],
                "carrier_acceptance_rate": carrier["acceptance_rate"],
                "modification_count": mods,
                "tender_lead_time_hours": round(lead_time, 1),
            })

        return orders

    def _simulate_shipper_performance(self, shipper_id: str) -> Dict[str, Any]:
        shipper = next((s for s in _SHIPPERS if s["id"] == shipper_id), _SHIPPERS[0])
        return {
            "shipper_id": shipper_id,
            "shipper_name": shipper["name"],
            "cancel_rate_90d": shipper["cancel_rate"],
            "reschedule_rate_90d": shipper["reschedule_rate"],
            "total_orders_90d": self._rng.randint(40, 200),
            "avg_lead_time_hours": self._rng.uniform(24, 96),
        }

    def _simulate_lane_performance(self, origin: str, destination: str) -> Dict[str, Any]:
        lane = next(
            (l for l in _LANES if l["origin"] == origin and l["destination"] == destination),
            {"origin": origin, "destination": destination, "on_time_rate": 0.85},
        )
        return {
            "origin": origin,
            "destination": destination,
            "on_time_rate_90d": lane["on_time_rate"],
            "avg_delay_hours": round((1 - lane["on_time_rate"]) * 8, 1),
            "total_shipments_90d": self._rng.randint(20, 150),
        }

    def _simulate_order_modifications(self, order_number: str) -> List[Dict[str, Any]]:
        seed = sum(ord(c) for c in order_number)
        rng = random.Random(seed)
        count = rng.randint(0, 4)
        mods = []
        fields = ["pickup_appointment", "load_weight_lbs", "carrier_id", "equipment_type", "commodity"]
        for j in range(count):
            mods.append({
                "modified_at": (datetime.utcnow() - timedelta(hours=rng.uniform(1, 72))).isoformat(),
                "field_changed": rng.choice(fields),
                "changed_by": rng.choice(["SHIPPER", "CARRIER", "DISPATCHER"]),
            })
        return sorted(mods, key=lambda x: x["modified_at"])
