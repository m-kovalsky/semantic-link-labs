"""Tests for the capacity metrics analysis, pricing, showback and the Capacity Analyzer widget flow."""

from datetime import date

import pandas as pd
import pytest

from sempy_labs.capacity import _metrics as m
from sempy_labs.capacity import _pricing as pricing

PRICES = {
    "Currency": "USD",
    "PAYG Per CU Hour": 0.18,
    "Reserved Per CU Hour": 0.107,
    "Overage Per CU Hour": 0.54,
    "Source": "Test",
}


def _util(days=3, total=20.0, delay=20.0, background=None, start="2026-12-01"):
    ts = pd.date_range(start, periods=2880 * days, freq="30s")
    bg = total / 2 if background is None else background
    df = pd.DataFrame(
        {
            "Capacity Id": "c1",
            "Timepoint": ts,
            "Interactive %": total - bg,
            "Background %": bg,
            "Interactive Delay %": delay,
            "Interactive Rejection %": 10.0,
            "Background Rejection %": 5.0,
            "Carry Forward %": 0.0,
            "Expected Burndown (min)": 0.0,
            "SKU CU (s)": 64 * 30.0,
            "Source": "Test",
        }
    )
    df["Total %"] = df["Interactive %"] + df["Background %"]
    return df[list(m._UTILIZATION_COLUMNS)]


def _cons(rows):
    return pd.DataFrame([dict(zip(m._CONSUMPTION_COLUMNS, r)) for r in rows])


def _titles(recs):
    return [r["Recommendation"] for r in recs]


# --------------------------------------------------------------------------- #
# Pricing
# --------------------------------------------------------------------------- #
def test_prices_are_derived_from_retail_price_meters():
    items = [
        {
            "type": "Consumption",
            "meterName": "Data Warehouse Capacity Usage CU",
            "unitOfMeasure": "1 Hour",
            "retailPrice": 0.22,
        },
        {
            "type": "Consumption",
            "meterName": "Notebook Capacity Usage CU",
            "unitOfMeasure": "1 Hour",
            "retailPrice": 0.22,
        },
        {
            "type": "Consumption",
            "meterName": "Odd meter Capacity Usage CU",
            "unitOfMeasure": "1 Hour",
            "retailPrice": 0.44,
        },
        {
            "type": "Consumption",
            "meterName": "Capacity Overage Capacity Usage CU",
            "unitOfMeasure": "1 Hour",
            "retailPrice": 0.66,
        },
        {
            "type": "Reservation",
            "meterName": "Fabric Capacity CU",
            "reservationTerm": "1 Year",
            "retailPrice": 1146.0,
        },
        {
            "type": "Reservation",
            "meterName": "Fabric Capacity CU",
            "reservationTerm": "3 Years",
            "retailPrice": 3438.0,
        },
    ]

    prices = pricing._prices_from_items(items)

    assert prices["payg"] == 0.22
    assert prices["overage"] == 0.66
    assert prices["reserved"] == pytest.approx(1146.0 / 8760)


def test_price_falls_back_to_list_price_when_the_api_is_unreachable(monkeypatch):
    def boom(region, currency):
        raise ConnectionError("offline")

    monkeypatch.setattr(pricing, "_fetch_retail_prices", boom)

    result = pricing.get_fabric_cu_price("West Europe", currency="EUR")

    assert result["Source"] == "Fallback list price"
    assert result["Region"] == "westeurope"
    assert result["Currency"] == "USD"
    assert result["PAYG Per CU Hour"] == pricing._FALLBACK_PAYG_PER_CU_HOUR


@pytest.mark.parametrize(
    "sku,cu",
    [
        ("F64", 64),
        ("f2", 2),
        ("P1", 64),
        ("P3", 256),
        ("EM2", 16),
        ("X9", None),
        (None, None),
    ],
)
def test_sku_capacity_units(sku, cu):
    assert m._sku_capacity_units(sku) == cu


# --------------------------------------------------------------------------- #
# Capacity Metrics app model
# --------------------------------------------------------------------------- #
def test_utilization_is_scaled_to_percent_by_the_cu_limit(monkeypatch):
    """Fractional measures (CU limit = 1) and percent measures (CU limit = 100) give the same output."""

    def fake_eval(limit):
        def _eval(dax, ds, ws):
            return pd.DataFrame(
                {
                    "TimePoints[TimePoint]": [
                        "2026-12-01T00:00:00",
                        "2026-12-01T00:00:30",
                    ],
                    "[B_P]": [0.3 * limit, 0.1 * limit],
                    "[I_P]": [0.2 * limit, 0.05 * limit],
                    "[CU_L]": [limit, limit],
                    "[SKU_CU_TP]": [1920, 1920],
                    "[I_Del_P]": [1.2 * limit, 0.5 * limit],
                    "[I_Rej_P]": [0.4 * limit, 0.2 * limit],
                    "[B_Rej_P]": [0.1 * limit, 0.1 * limit],
                    "[CO_C_P]": [0.0, 0.0],
                    "[Exp_BD_M]": [0.0, 0.0],
                }
            )

        return _eval

    monkeypatch.setattr(m, "_detect_metrics_version", lambda ds, ws: "v53")
    results = []
    for limit in (1.0, 100.0):
        monkeypatch.setattr(m, "_evaluate", fake_eval(limit))
        results.append(
            m._metrics_utilization(
                "c1", date(2026, 12, 1), date(2026, 12, 1), "ds", "ws"
            )
        )

    for df in results:
        assert df["Total %"].tolist() == pytest.approx([50.0, 15.0])
        assert df["Interactive Delay %"].tolist() == pytest.approx([120.0, 50.0])


def test_metrics_version_falls_back_to_legacy_and_rejects_unknown_models(monkeypatch):
    monkeypatch.setattr(m, "_metrics_version_cache", {})

    def legacy_only(dax, ds, ws):
        if "Blocked workspaces" in dax:
            raise RuntimeError("measure not found")
        return pd.DataFrame({"x": [1]})

    monkeypatch.setattr(m, "_evaluate", legacy_only)
    assert m._detect_metrics_version("ds1", "ws") == "legacy"

    def nothing(dax, ds, ws):
        raise RuntimeError("no")

    monkeypatch.setattr(m, "_evaluate", nothing)
    with pytest.raises(ValueError, match="older than v40"):
        m._detect_metrics_version("ds2", "ws")


def test_queries_use_the_date_filter_of_the_model_version():
    day = date(2026, 12, 5)

    assert "'Dates'[Date]" in m._utilization_dax("v53", "c1", day)
    assert "'TimePoints'[Date] = DATE(2026, 12, 5)" in m._utilization_dax(
        "legacy", "c1", day
    )
    assert "'Capacities'[Capacity Id]" in m._consumption_dax("v53", "c1", day, day)


def test_events_kql_reads_flattened_or_nested_payloads():
    kql = m._events_kql("CapacityEvents", "ABC", date(2026, 12, 1), date(2026, 12, 2))

    assert "['CapacityEvents']" in kql
    assert "column_ifexists('windowStartTime', '')" in kql
    assert "column_ifexists('data', dynamic(null))['windowStartTime']" in kql
    assert "tolower(capacityId) == 'abc'" in kql
    assert "windowStartTime < datetime(2026-12-03)" in kql


# --------------------------------------------------------------------------- #
# Analysis
# --------------------------------------------------------------------------- #
def test_throttling_windows_group_contiguous_timepoints():
    util = _util(days=1)
    util.loc[100:109, "Interactive Delay %"] = 130.0
    util.loc[500:501, "Background Rejection %"] = 150.0

    windows = m._throttling_windows(util)

    assert windows["Kind"].tolist() == ["Interactive delay", "Background rejection"]
    assert windows["Duration (min)"].tolist() == pytest.approx([5.0, 1.0])


def test_quiet_capacity_is_recommended_to_downsize_and_pause_idle_hours():
    util = _util(days=7, total=12.0)
    # Nights (00:00-06:59 UTC) are idle every day.
    util.loc[
        util["Timepoint"].dt.hour < 7, ["Interactive %", "Background %", "Total %"]
    ] = 0.0

    recs = m._build_recommendations(
        "Cap", "c1", "F64", 64, util, None, PRICES, 7, surge_protection_enabled=True
    )

    titles = _titles(recs)
    assert "Downsize from F64 to F32" in titles
    pause = next(
        r for r in recs if r["Recommendation"].startswith("Pause the capacity")
    )
    assert "~49 idle hours" in pause["Recommendation"]
    assert pause["Estimated Monthly Savings"] == pytest.approx(
        49 * 730 / 168 * 64 * 0.18, rel=1e-3
    )
    assert not any("reservation" in t for t in titles)


def test_throttled_capacity_gets_throttling_sizing_and_surge_recommendations():
    util = _util(days=1, total=70.0)
    util.loc[0:200, "Interactive Delay %"] = 140.0

    recs = m._build_recommendations(
        "Cap", "c1", "F64", 64, util, None, PRICES, 1, surge_protection_enabled=False
    )

    titles = _titles(recs)
    assert "Interactive operations were delayed by throttling" in titles
    assert "Enable surge protection" in titles
    assert any(t.startswith("Throttling recurs") for t in titles)
    assert not any(t.startswith("Downsize") for t in titles)
    assert recs[0]["Severity"] == "High"


def test_item_recommendations_cover_heavy_failing_and_frequently_refreshed_items():
    day = pd.Timestamp("2026-12-01")
    cons = _cons(
        [
            [
                "c1",
                day,
                "w1",
                "Sales",
                "m1",
                "Sales Model",
                "SemanticModel",
                "Dataset Scheduled Refresh",
                700000.0,
                1,
                0,
                1,
                120,
                60,
                50,
                0,
                10,
                0,
            ],
            [
                "c1",
                day,
                "w2",
                "Eng",
                "n1",
                "Loader",
                "Notebook",
                "Notebook Run",
                300000.0,
                1,
                0,
                1,
                4,
                4,
                0,
                0,
                0,
                0,
            ],
        ]
    )

    recs = m._build_recommendations(
        "Cap", "c1", "F64", 64, _util(days=1), cons, PRICES, 1, True
    )

    titles = _titles(recs)
    assert "'Sales Model' (SemanticModel) accounts for 70% of the CU consumed" in titles
    assert "'Loader' (Notebook) accounts for 30% of the CU consumed" in titles
    assert "'Sales Model' fails or is cancelled in 50% of its operations" in titles
    assert "'Sales Model' refreshes 120 times per day" in titles
    failing = next(r for r in recs if "fails" in r["Recommendation"])
    # Half of the model's consumption (700,000 CU-s/day) is wasted, priced per month.
    assert failing["Estimated Monthly Savings"] == pytest.approx(
        0.5 * 700000 / 3600 * 0.18 * 730 / 24, rel=1e-3
    )
    assert failing["Item Id"] == "m1"


def test_under_used_capacities_in_one_region_are_consolidated():
    def entry(cid, cu, p95, region="West Europe"):
        return {
            "info": {"id": cid, "name": cid, "cu": cu, "region": region},
            "summary": {"timepoints": 10, "p95": p95},
            "prices": PRICES,
        }

    recs = m._consolidation_recommendations(
        [entry("a", 64, 20), entry("b", 32, 10), entry("c", 64, 15, "East US")]
    )

    assert len(recs) == 1
    assert recs[0]["Capacity Name"] == "a, b"
    assert recs[0]["Estimated Monthly Savings"] == pytest.approx(32 * 730 * 0.18)


def test_showback_allocates_the_whole_capacity_cost_by_share(monkeypatch):
    monkeypatch.setattr(m, "_resolve_capacity", lambda c: "c1")
    monkeypatch.setattr(
        m,
        "_capacity_info",
        lambda c: {"id": "c1", "name": "c1", "sku": "F2", "cu": 2, "region": ""},
    )
    monkeypatch.setattr(m, "_price_for", lambda info, p, r, c: dict(PRICES))
    day = pd.Timestamp("2026-12-01")
    cons = _cons(
        [
            [
                "c1",
                day,
                "w1",
                "Sales",
                "i1",
                "A",
                "Report",
                "Query",
                3600.0,
                1,
                0,
                1,
                1,
                1,
                0,
                0,
                0,
                0,
            ],
            [
                "c1",
                day,
                "w2",
                "Eng",
                "i2",
                "B",
                "Notebook",
                "Run",
                10800.0,
                1,
                0,
                1,
                1,
                1,
                0,
                0,
                0,
                0,
            ],
        ]
    )

    df = m.capacity_showback(
        start_date="2026-12-01", end_date="2026-12-01", consumption=cons
    )

    assert df["Group Name"].tolist() == ["Eng", "Sales"]
    assert df["Consumed Cost"].tolist() == pytest.approx([0.54, 0.18])
    # F2 for 24 hours at 0.18 = 8.64, split 75 / 25.
    assert df["Allocated Cost"].tolist() == pytest.approx([6.48, 2.16])


def test_showback_rejects_unknown_groupings():
    with pytest.raises(ValueError, match="Invalid group_by"):
        m.capacity_showback(group_by="team")


def test_history_only_appends_rows_not_saved_before():
    new = pd.DataFrame(
        {
            "Capacity_Id": ["C1", "c1", "c1"],
            "Timepoint": pd.to_datetime(
                ["2026-12-01 00:00:00", "2026-12-01 00:00:30", "2026-12-01 00:01:00"]
            ),
            "Total": [1, 2, 3],
        }
    )
    existing = pd.DataFrame(
        {
            "Capacity_Id": ["c1"],
            "Timepoint": [pd.Timestamp("2026-12-01 00:00:00").to_pydatetime()],
        }
    )

    kept = m._anti_join(new, existing, ["Capacity_Id", "Timepoint"])

    assert kept["Total"].tolist() == [2, 3]


# --------------------------------------------------------------------------- #
# Widget flow
# --------------------------------------------------------------------------- #
@pytest.fixture
def analyzer(monkeypatch):
    pytest.importorskip("anywidget")
    import IPython.display
    from sempy_labs.capacity import _capacity_analyzer as ca

    shown = {}
    monkeypatch.setattr(IPython.display, "display", lambda w: shown.setdefault("w", w))
    monkeypatch.setattr(m, "_resolve_capacity", lambda c: "c1")
    monkeypatch.setattr(
        m, "_resolve_metrics_model", lambda d=None, w=None: ("ds", "ws")
    )
    monkeypatch.setattr(m, "_detect_metrics_version", lambda d, w: "v53")
    monkeypatch.setattr(
        m,
        "_metrics_utilization",
        lambda cap, start, end, ds, ws: _util(days=1, start=str(start)),
    )
    monkeypatch.setattr(m, "list_capacity_consumption", lambda **k: _cons([]))
    monkeypatch.setattr(
        m,
        "_capacity_info",
        lambda c: {"id": c, "name": "Prod", "sku": "F64", "cu": 64, "region": ""},
    )
    monkeypatch.setattr(m, "_price_for", lambda info, p, r, c: dict(PRICES))
    monkeypatch.setattr(m, "_surge_protection_enabled", lambda c: True)

    ca.capacity_analyzer()
    w = shown["w"]

    def act(**payload):
        w.pending_action = payload
        w.run = w.run + 1

    return w, act


def test_analyzer_runs_one_step_per_request_and_publishes_results(analyzer):
    w, act = analyzer

    act(action="analyze", config={"capacity_id": "c1", "days": 2})
    labels = []
    while not w.progress.get("done"):
        labels.append(w.progress["label"])
        act(action="step", job=w.progress["job"])

    assert sum(label.startswith("Reading utilization") for label in labels) == 2
    assert w.screen == "results"
    assert w.results["summary"]["timepoints"] == 2 * 2880
    assert w.results["series"]["x"]
    assert w.results["recommendations"]


def test_analyzer_cancel_ignores_late_steps(analyzer):
    w, act = analyzer

    act(action="analyze", config={"capacity_id": "c1", "days": 3})
    job = w.progress["job"]
    act(action="cancel", job=job)
    act(action="step", job=job)

    assert w.screen == "setup"
    assert w.progress.get("cancelled") is True
    assert w.results == {}


def test_analyzer_reports_a_missing_metrics_app(analyzer, monkeypatch):
    w, act = analyzer

    def missing(d=None, w=None):
        raise ValueError("The 'Fabric Capacity Metrics' semantic model was not found.")

    monkeypatch.setattr(m, "_resolve_metrics_model", missing)
    act(action="analyze", config={"capacity_id": "c1", "days": 1})
    act(action="step", job=w.progress["job"])

    assert w.screen == "setup"
    assert w.status["kind"] == "error"
    assert "was not found" in w.status["message"]


def test_analyzer_assets_are_fully_substituted():
    from sempy_labs.capacity import _capacity_analyzer as ca

    for token in ("__IC_", "__SLLS_", "__ANALYTICS_JS__", "__SEARCH_SELECT"):
        assert token not in ca._WIDGET_JS
    assert "__LIGHT__" not in ca._WIDGET_CSS and "__DARK__" not in ca._WIDGET_CSS
