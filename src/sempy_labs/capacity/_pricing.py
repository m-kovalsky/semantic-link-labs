from collections import Counter
from functools import lru_cache
from typing import Optional

import requests
from sempy._utils._log import log

# Public list prices (USD, East US) used when the Azure Retail Prices API cannot
# be reached, e.g. from a notebook without outbound internet access.
_FALLBACK_PAYG_PER_CU_HOUR = 0.18
_FALLBACK_RESERVED_DISCOUNT = 0.4065
_FALLBACK_OVERAGE_MULTIPLIER = 3.0
_HOURS_PER_YEAR = 8760

_RETAIL_PRICES_URL = "https://prices.azure.com/api/retail/prices"


def _normalize_region(region: Optional[str]) -> str:
    """Converts a capacity region ('West Europe') into an ARM region name ('westeurope')."""

    return "".join(str(region or "").lower().split())


@lru_cache(maxsize=64)
def _fetch_retail_prices(region: str, currency: str) -> tuple:
    """Returns the 'Microsoft Fabric' retail price items for a region (cached per kernel)."""

    params = {
        "currencyCode": f"'{currency}'",
        "$filter": f"serviceName eq 'Microsoft Fabric' and armRegionName eq '{region}'",
    }
    url = _RETAIL_PRICES_URL
    items = []
    # The API pages through ~100 items at a time; a handful of pages covers
    # every Fabric meter in a region.
    for _ in range(20):
        response = requests.get(url, params=params, timeout=15)
        response.raise_for_status()
        body = response.json()
        items.extend(body.get("Items", []))
        url = body.get("NextPageLink")
        params = None
        if not url:
            break

    return tuple(items)


def _prices_from_items(items) -> dict:
    """Derives PAYG / reserved / overage $ per CU-hour from retail price items."""

    payg_prices = [
        float(i.get("retailPrice", 0))
        for i in items
        if i.get("type") == "Consumption"
        and str(i.get("meterName", "")).endswith("Capacity Usage CU")
        and "Overage" not in str(i.get("meterName", ""))
        and i.get("unitOfMeasure") == "1 Hour"
    ]
    if not payg_prices:
        return {}

    # Every workload meter carries the same base CU price; the mode is robust to
    # the odd meter which is priced differently.
    payg = Counter(payg_prices).most_common(1)[0][0]

    overage = next(
        (
            float(i.get("retailPrice", 0))
            for i in items
            if i.get("type") == "Consumption"
            and "Capacity Overage" in str(i.get("meterName", ""))
        ),
        payg * _FALLBACK_OVERAGE_MULTIPLIER,
    )

    reserved = next(
        (
            float(i.get("retailPrice", 0)) / _HOURS_PER_YEAR
            for i in items
            if i.get("type") == "Reservation"
            and i.get("meterName") == "Fabric Capacity CU"
            and i.get("reservationTerm") == "1 Year"
        ),
        payg * (1 - _FALLBACK_RESERVED_DISCOUNT),
    )

    return {"payg": payg, "reserved": reserved, "overage": overage}


@log
def get_fabric_cu_price(region: Optional[str] = None, currency: str = "USD") -> dict:
    """
    Returns the list price of one Fabric capacity unit (CU) hour in a region.

    Prices come from the public `Azure Retail Prices API <https://learn.microsoft.com/rest/api/cost-management/retail-prices/azure-retail-prices>`_.
    When the API cannot be reached, the East US list price is returned instead
    (see the 'Source' key). Negotiated / enterprise discounts are not reflected.

    Parameters
    ----------
    region : str, default=None
        The Azure region of the capacity (e.g. 'West Europe' or 'westeurope').
        Defaults to None which resolves to 'eastus'.
    currency : str, default="USD"
        The ISO currency code of the returned prices.

    Returns
    -------
    dict
        A dictionary with the keys 'Region', 'Currency', 'PAYG Per CU Hour',
        'Reserved Per CU Hour' (1-year reservation), 'Overage Per CU Hour' and
        'Source' ('Azure Retail Prices API' or 'Fallback list price').
    """

    arm_region = _normalize_region(region) or "eastus"
    currency = str(currency or "USD").upper()

    prices = {}
    try:
        prices = _prices_from_items(_fetch_retail_prices(arm_region, currency))
    except Exception:
        prices = {}

    if prices:
        source = "Azure Retail Prices API"
    else:
        source = "Fallback list price"
        currency = "USD"
        prices = {
            "payg": _FALLBACK_PAYG_PER_CU_HOUR,
            "reserved": _FALLBACK_PAYG_PER_CU_HOUR * (1 - _FALLBACK_RESERVED_DISCOUNT),
            "overage": _FALLBACK_PAYG_PER_CU_HOUR * _FALLBACK_OVERAGE_MULTIPLIER,
        }

    return {
        "Region": arm_region,
        "Currency": currency,
        "PAYG Per CU Hour": round(prices["payg"], 6),
        "Reserved Per CU Hour": round(prices["reserved"], 6),
        "Overage Per CU Hour": round(prices["overage"], 6),
        "Source": source,
    }
