import re
from datetime import date, datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple
from uuid import UUID

import numpy as np
import pandas as pd
from sempy._utils._log import log

import sempy_labs._icons as icons
from sempy_labs._helper_functions import (
    _base_api,
    _create_dataframe,
    resolve_capacity_id,
    resolve_dataset_name_and_id,
    resolve_workspace_name_and_id,
)

_METRICS_DATASET_NAME = "Fabric Capacity Metrics"

# Base capacity units of the legacy Power BI Premium / Embedded SKUs.
_LEGACY_SKU_CU = {
    "P1": 64,
    "P2": 128,
    "P3": 256,
    "P4": 512,
    "P5": 1024,
    "EM1": 8,
    "EM2": 16,
    "EM3": 32,
    "A1": 8,
    "A2": 16,
    "A3": 32,
    "A4": 64,
    "A5": 128,
    "A6": 256,
    "A7": 512,
    "A8": 1024,
}

# Interactive delay / rejection and background rejection begin above 100%.
_THROTTLE_THRESHOLD = 100.0
_TIMEPOINT_SECONDS = 30
_HOURS_PER_MONTH = 730

_UTILIZATION_COLUMNS = {
    "Capacity Id": "string",
    "Timepoint": "datetime",
    "Interactive %": "float",
    "Background %": "float",
    "Total %": "float",
    "Interactive Delay %": "float",
    "Interactive Rejection %": "float",
    "Background Rejection %": "float",
    "Carry Forward %": "float",
    "Expected Burndown (min)": "float",
    "SKU CU (s)": "float",
    "Source": "string",
}

_CONSUMPTION_COLUMNS = {
    "Capacity Id": "string",
    "Date": "datetime",
    "Workspace Id": "string",
    "Workspace Name": "string",
    "Item Id": "string",
    "Item Name": "string",
    "Item Kind": "string",
    "Operation": "string",
    "CU (s)": "float",
    "Duration (s)": "float",
    "Throttling (min)": "float",
    "Users": "int",
    "Operations": "int",
    "Successful Operations": "int",
    "Failed Operations": "int",
    "Rejected Operations": "int",
    "Cancelled Operations": "int",
    "Invalid Operations": "int",
}

_metrics_model_cache: Dict[Tuple[str, str], Tuple[str, str]] = {}
_metrics_version_cache: Dict[Tuple[str, str], str] = {}


# --------------------------------------------------------------------------- #
# Low level helpers
# --------------------------------------------------------------------------- #
def _evaluate(dax: str, dataset_id: str, workspace_id: str) -> pd.DataFrame:
    """Runs a DAX query over XMLA (no 100k row cap, unlike executeQueries)."""

    import sempy.fabric as fabric

    return pd.DataFrame(
        fabric.evaluate_dax(dataset=dataset_id, workspace=workspace_id, dax_string=dax)
    )


def _clean_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Turns DAX result headers such as 'Items[Item Id]' or '[S_CU]' into 'Item Id' / 'S_CU'."""

    renamed = {}
    for c in df.columns:
        m = re.search(r"\[([^\]]+)\]\s*$", str(c))
        renamed[c] = m.group(1) if m else str(c)
    return df.rename(columns=renamed)


def _dax_str(value) -> str:
    return '"' + str(value).replace('"', '""') + '"'


def _to_date(value) -> date:
    if value is None:
        return datetime.now(timezone.utc).date()
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return pd.to_datetime(str(value)).date()


def _date_range(start_date, end_date, default_days: int = 14) -> Tuple[date, date]:
    end = _to_date(end_date)
    start = (
        _to_date(start_date)
        if start_date is not None
        else end - timedelta(days=default_days - 1)
    )
    if start > end:
        raise ValueError(
            f"{icons.red_dot} The start date ({start}) must be on or before the end date ({end})."
        )
    return start, end


def _dax_date(d: date) -> str:
    return f"DATE({d.year}, {d.month}, {d.day})"


def _sku_capacity_units(sku: Optional[str]) -> Optional[int]:
    """Base capacity units of a SKU ('F64' -> 64, 'P1' -> 64)."""

    s = str(sku or "").strip().upper()
    if not s:
        return None
    if s in _LEGACY_SKU_CU:
        return _LEGACY_SKU_CU[s]
    m = re.fullmatch(r"F(\d+)", s)
    return int(m.group(1)) if m else None


def _next_sku_down(cu: int) -> Optional[int]:
    return cu // 2 if cu and cu >= 4 else None


def _capacity_info(capacity_id: str) -> dict:
    """Display name, SKU, base CUs and region of a capacity (best effort)."""

    info = {"id": capacity_id, "name": capacity_id, "sku": "", "cu": None, "region": ""}
    try:
        response = _base_api(request="/v1/capacities", client="fabric_sp").json()
        for c in response.get("value", []):
            if str(c.get("id", "")).lower() == str(capacity_id).lower():
                info.update(
                    name=c.get("displayName") or capacity_id,
                    sku=c.get("sku") or "",
                    cu=_sku_capacity_units(c.get("sku")),
                    region=c.get("region") or "",
                )
                break
    except Exception:
        pass
    return info


def _resolve_capacity(capacity) -> str:
    return str(resolve_capacity_id(capacity)).lower()


# --------------------------------------------------------------------------- #
# Capacity Metrics app semantic model
# --------------------------------------------------------------------------- #
def _resolve_metrics_model(
    dataset: Optional[str | UUID] = None, workspace: Optional[str | UUID] = None
) -> Tuple[str, str]:
    """Locates the Fabric Capacity Metrics app semantic model; returns (dataset_id, workspace_id)."""

    key = (str(dataset or ""), str(workspace or ""))
    if key in _metrics_model_cache:
        return _metrics_model_cache[key]

    if dataset is not None or workspace is not None:
        _, workspace_id = resolve_workspace_name_and_id(workspace)
        _, dataset_id = resolve_dataset_name_and_id(
            dataset or _METRICS_DATASET_NAME, workspace_id
        )
        result = (str(dataset_id), str(workspace_id))
        _metrics_model_cache[key] = result
        return result

    workspaces = []
    for page in _base_api(
        request="/v1/workspaces", uses_pagination=True, client="fabric_sp"
    ):
        workspaces.extend(page.get("value", []))
    # The app installs into a workspace named 'Microsoft Fabric Capacity
    # Metrics' (optionally suffixed), so search those first.
    workspaces.sort(
        key=lambda w: (
            "capacity metrics" not in str(w.get("displayName", "")).lower(),
            str(w.get("displayName", "")).lower(),
        )
    )
    for w in workspaces:
        try:
            pages = _base_api(
                request=f"/v1/workspaces/{w.get('id')}/semanticModels",
                uses_pagination=True,
                client="fabric_sp",
            )
        except Exception:
            continue
        for page in pages:
            for m in page.get("value", []):
                if str(m.get("displayName", "")).strip() == _METRICS_DATASET_NAME:
                    result = (str(m.get("id")), str(w.get("id")))
                    _metrics_model_cache[key] = result
                    return result

    raise ValueError(
        f"{icons.red_dot} The '{_METRICS_DATASET_NAME}' semantic model was not found. Install the "
        "Microsoft Fabric Capacity Metrics app (https://learn.microsoft.com/fabric/enterprise/metrics-app-install) "
        "or pass the 'metrics_dataset' and 'metrics_workspace' parameters."
    )


def _detect_metrics_version(dataset_id: str, workspace_id: str) -> str:
    """Returns 'v53' (Dates-based filters) or 'legacy' (v40 - v52)."""

    key = (dataset_id, workspace_id)
    if key in _metrics_version_cache:
        return _metrics_version_cache[key]

    probes = (
        ("v53", "EVALUATE ROW(\"x\", 'All Measures'[Blocked workspaces (Day)])"),
        ("legacy", "EVALUATE ROW(\"x\", 'All Measures'[Background billable CU %])"),
    )
    for version, dax in probes:
        try:
            _evaluate(dax, dataset_id, workspace_id)
            _metrics_version_cache[key] = version
            return version
        except Exception:
            continue

    raise ValueError(
        f"{icons.red_dot} The Capacity Metrics semantic model could not be queried or is older than v40. "
        "Update the Microsoft Fabric Capacity Metrics app to the latest version."
    )


def _capacity_filter(version: str, capacity_id: str) -> str:
    if version == "v53":
        return f"TREATAS({{{_dax_str(capacity_id)}}}, 'Capacities'[Capacity Id])"
    return f"FILTER(Capacities, Capacities[capacity Id] = {_dax_str(capacity_id)})"


def _utilization_dax(version: str, capacity_id: str, day: date) -> str:
    if version == "v53":
        date_filter = f"TREATAS({{{_dax_date(day)}}}, 'Dates'[Date])"
    else:
        date_filter = f"FILTER(TimePoints, 'TimePoints'[Date] = {_dax_date(day)})"

    return f"""
DEFINE
    MPARAMETER 'CapacitiesList' = {{ {_dax_str(capacity_id)} }}
EVALUATE
SUMMARIZECOLUMNS(
    'TimePoints'[TimePoint],
    {_capacity_filter(version, capacity_id)},
    {date_filter},
    "B_P", 'All Measures'[Background billable CU %],
    "I_P", 'All Measures'[Interactive billable CU %],
    "CU_L", 'All Measures'[CU limit],
    "SKU_CU_TP", 'All Measures'[SKU CU by timepoint],
    "I_Del_P", 'All Measures'[Dynamic interactive delay %],
    "I_Rej_P", 'All Measures'[Dynamic interactive rejection %],
    "B_Rej_P", 'All Measures'[Dynamic background rejection %],
    "CO_C_P", 'All Measures'[Cumulative carry over %],
    "Exp_BD_M", 'All Measures'[Expected burndown in minutes]
)
"""


def _consumption_dax(version: str, capacity_id: str, start: date, end: date) -> str:
    return f"""
DEFINE
    MPARAMETER 'CapacitiesList' = {{ {_dax_str(capacity_id)} }}
    VAR __Dates =
        FILTER(
            KEEPFILTERS(VALUES('Metrics By Item Operation And Day'[Date])),
            'Metrics By Item Operation And Day'[Date] >= {_dax_date(start)}
                && 'Metrics By Item Operation And Day'[Date] <= {_dax_date(end)}
        )
    VAR __Core =
        SUMMARIZECOLUMNS(
            Items[Workspace Id],
            'Metrics By Item Operation And Day'[Date],
            'Metrics By Item Operation And Day'[Item Id],
            'Items'[Item Kind],
            'Metrics By Item Operation And Day'[Operation name],
            {_capacity_filter(version, capacity_id)},
            __Dates,
            "S_CU", SUM('Metrics By Item Operation And Day'[CU (s)]),
            "S_Dur", SUM('Metrics By Item Operation And Day'[Duration (s)]),
            "TH_M", SUM('Metrics By Item Operation And Day'[Throttling (min)]),
            "C_U", SUM('Metrics By Item Operation And Day'[Users]),
            "C_O", SUM('Metrics By Item Operation And Day'[Operations]),
            "C_SO", SUM('Metrics By Item Operation And Day'[Successful operations]),
            "C_FO", SUM('Metrics By Item Operation And Day'[Failed operations]),
            "C_RO", SUM('Metrics By Item Operation And Day'[Rejected operations]),
            "C_CO", SUM('Metrics By Item Operation And Day'[Cancelled operations]),
            "C_IO", SUM('Metrics By Item Operation And Day'[Invalid operations])
        )
EVALUATE
    FILTER(__Core, [S_CU] > 0)
"""


def _item_names_dax(version: str, capacity_id: str) -> str:
    return f"""
DEFINE
    MPARAMETER 'CapacitiesList' = {{ {_dax_str(capacity_id)} }}
EVALUATE
CALCULATETABLE(
    SUMMARIZE(Items, Items[Item Id], Items[Item name], Items[Workspace Id], Items[Workspace name]),
    {_capacity_filter(version, capacity_id)}
)
"""


def _metrics_utilization(
    capacity_id: str, start: date, end: date, dataset_id: str, workspace_id: str
) -> pd.DataFrame:
    version = _detect_metrics_version(dataset_id, workspace_id)
    frames = []
    day = start
    # One query per day keeps each result small (2,880 timepoints per day).
    while day <= end:
        raw = _clean_columns(
            _evaluate(
                _utilization_dax(version, capacity_id, day), dataset_id, workspace_id
            )
        )
        if not raw.empty:
            frames.append(raw)
        day += timedelta(days=1)

    if not frames:
        return _create_dataframe(columns=_UTILIZATION_COLUMNS)

    raw = pd.concat(frames, ignore_index=True)

    def col(name):
        return pd.to_numeric(raw.get(name), errors="coerce")

    # The model's percentages are relative to its 'CU limit' line (100 on a
    # 0-100 scale); normalizing on it keeps the output in percent whatever the
    # app version's scale is.
    limit = col("CU_L").replace(0, np.nan).fillna(100.0)
    scale = 100.0 / limit

    df = pd.DataFrame(
        {
            "Capacity Id": capacity_id,
            "Timepoint": pd.to_datetime(raw.get("TimePoint"), errors="coerce"),
            "Interactive %": col("I_P") * scale,
            "Background %": col("B_P") * scale,
            "Interactive Delay %": col("I_Del_P") * scale,
            "Interactive Rejection %": col("I_Rej_P") * scale,
            "Background Rejection %": col("B_Rej_P") * scale,
            "Carry Forward %": col("CO_C_P") * scale,
            "Expected Burndown (min)": col("Exp_BD_M"),
            "SKU CU (s)": col("SKU_CU_TP"),
            "Source": "Capacity Metrics app",
        }
    )
    df["Total %"] = df["Interactive %"].fillna(0) + df["Background %"].fillna(0)
    df = df[list(_UTILIZATION_COLUMNS)]
    return (
        df.dropna(subset=["Timepoint"]).sort_values("Timepoint").reset_index(drop=True)
    )


def _events_kql(table: str, capacity_id: str, start: date, end: date) -> str:
    def field(name: str, kind: str) -> str:
        # Eventstream can land the event payload either flattened into columns
        # or nested in a dynamic 'data' column; read whichever exists.
        return (
            f"{name} = to{kind}(coalesce(tostring(column_ifexists('{name}', '')), "
            f"tostring(column_ifexists('data', dynamic(null))['{name}'])))"
        )

    fields = ",\n    ".join(
        [
            field("capacityId", "string"),
            field("windowStartTime", "datetime"),
            field("baseCapacityUnits", "real"),
            field("utilizationInteractive", "real"),
            field("utilizationBackground", "real"),
            field("interactiveDelayThresholdPercentage", "real"),
            field("interactiveRejectionThresholdPercentage", "real"),
            field("backgroundRejectionThresholdPercentage", "real"),
            field("overageTotalCapacityUnitMs", "real"),
        ]
    )
    end_exclusive = end + timedelta(days=1)
    return f"""
['{table}']
| extend
    {fields}
| where tolower(capacityId) == '{capacity_id.lower()}'
| where windowStartTime >= datetime({start.isoformat()}) and windowStartTime < datetime({end_exclusive.isoformat()})
| extend Budget = baseCapacityUnits * 1000.0 * 30.0
| project
    Timepoint = windowStartTime,
    InteractivePct = iff(Budget > 0, utilizationInteractive / Budget * 100.0, real(null)),
    BackgroundPct = iff(Budget > 0, utilizationBackground / Budget * 100.0, real(null)),
    DelayPct = interactiveDelayThresholdPercentage,
    InteractiveRejectionPct = interactiveRejectionThresholdPercentage,
    BackgroundRejectionPct = backgroundRejectionThresholdPercentage,
    CarryForwardPct = iff(Budget > 0, overageTotalCapacityUnitMs / Budget * 100.0, real(null)),
    SkuCuSeconds = baseCapacityUnits * 30.0
| order by Timepoint asc
"""


def _events_utilization(
    capacity_id: str,
    start: date,
    end: date,
    eventhouse_database: str,
    eventhouse_workspace,
    events_table: str,
) -> pd.DataFrame:
    from sempy_labs._kusto import query_kusto

    raw = query_kusto(
        query=_events_kql(events_table, capacity_id, start, end),
        kql_database=eventhouse_database,
        workspace=eventhouse_workspace,
    )
    if raw is None or raw.empty:
        return _create_dataframe(columns=_UTILIZATION_COLUMNS)

    def col(name):
        return pd.to_numeric(raw.get(name), errors="coerce")

    df = pd.DataFrame(
        {
            "Capacity Id": capacity_id,
            "Timepoint": pd.to_datetime(
                raw.get("Timepoint"), errors="coerce", utc=True
            ).dt.tz_localize(None),
            "Interactive %": col("InteractivePct"),
            "Background %": col("BackgroundPct"),
            "Interactive Delay %": col("DelayPct"),
            "Interactive Rejection %": col("InteractiveRejectionPct"),
            "Background Rejection %": col("BackgroundRejectionPct"),
            "Carry Forward %": col("CarryForwardPct"),
            "Expected Burndown (min)": np.nan,
            "SKU CU (s)": col("SkuCuSeconds"),
            "Source": "Capacity overview events",
        }
    )
    df["Total %"] = df["Interactive %"].fillna(0) + df["Background %"].fillna(0)
    df = df[list(_UTILIZATION_COLUMNS)]
    # Best-effort delivery can emit a window more than once.
    return (
        df.dropna(subset=["Timepoint"])
        .drop_duplicates(subset=["Timepoint"], keep="last")
        .sort_values("Timepoint")
        .reset_index(drop=True)
    )


@log
def list_capacity_utilization(
    capacity: Optional[str | UUID] = None,
    start_date: Optional[str | date] = None,
    end_date: Optional[str | date] = None,
    source: str = "metrics_app",
    metrics_dataset: Optional[str | UUID] = None,
    metrics_workspace: Optional[str | UUID] = None,
    eventhouse_database: Optional[str | UUID] = None,
    eventhouse_workspace: Optional[str | UUID] = None,
    events_table: str = "CapacityOverviewEvents",
) -> pd.DataFrame:
    """
    Returns the smoothed utilization of a Fabric capacity for every 30-second timepoint.

    Two sources are supported:

    * ``"metrics_app"`` - the `Microsoft Fabric Capacity Metrics app <https://learn.microsoft.com/fabric/enterprise/metrics-app>`_
      semantic model (v40 or later), queried over XMLA. It retains the last 14 days.
    * ``"events"`` - `Fabric capacity overview events <https://learn.microsoft.com/fabric/real-time-hub/explore-fabric-capacity-overview-events>`_
      (``Microsoft.Fabric.Capacity.Summary``) routed by an eventstream into an eventhouse table, which
      can hold any amount of history.

    Parameters
    ----------
    capacity : str | uuid.UUID, default=None
        The capacity name or ID.
        Defaults to None which resolves to the capacity of the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the capacity of the workspace of the notebook.
    start_date : str | datetime.date, default=None
        The first day (UTC) to return. Defaults to 13 days before ``end_date`` (14 days in total).
    end_date : str | datetime.date, default=None
        The last day (UTC) to return. Defaults to today.
    source : str, default="metrics_app"
        The data source: ``"metrics_app"`` or ``"events"``.
    metrics_dataset : str | uuid.UUID, default=None
        The name or ID of the Capacity Metrics semantic model.
        Defaults to None which searches your workspaces for the 'Fabric Capacity Metrics' model.
    metrics_workspace : str | uuid.UUID, default=None
        The workspace of the Capacity Metrics semantic model.
    eventhouse_database : str | uuid.UUID, default=None
        The KQL database holding the capacity overview events. Required when ``source="events"``.
    eventhouse_workspace : str | uuid.UUID, default=None
        The workspace of the KQL database.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    events_table : str, default="CapacityOverviewEvents"
        The table in the KQL database holding the capacity overview events.

    Returns
    -------
    pandas.DataFrame
        One row per timepoint. Percentages are relative to the capacity's base capacity units (100 = fully used);
        interactive delay starts when 'Interactive Delay %' exceeds 100, rejections when the rejection columns exceed 100.
    """

    capacity_id = _resolve_capacity(capacity)
    start, end = _date_range(start_date, end_date)
    source = str(source or "metrics_app").lower()

    if source == "events":
        if not eventhouse_database:
            raise ValueError(
                f"{icons.red_dot} The 'eventhouse_database' parameter is required when source='events'."
            )
        return _events_utilization(
            capacity_id,
            start,
            end,
            eventhouse_database,
            eventhouse_workspace,
            events_table,
        )
    if source != "metrics_app":
        raise ValueError(
            f"{icons.red_dot} Invalid source '{source}'. Valid options: 'metrics_app', 'events'."
        )

    dataset_id, workspace_id = _resolve_metrics_model(
        metrics_dataset, metrics_workspace
    )
    return _metrics_utilization(capacity_id, start, end, dataset_id, workspace_id)


def _item_names(
    version: str, capacity_id: str, dataset_id: str, workspace_id: str, workspace_ids
) -> Tuple[Dict[str, str], Dict[str, str]]:
    """Maps item / workspace IDs to names: from the metrics model, else the Fabric REST API."""

    items, workspaces = {}, {}
    try:
        df = _clean_columns(
            _evaluate(_item_names_dax(version, capacity_id), dataset_id, workspace_id)
        )
        for _, r in df.iterrows():
            items[str(r.get("Item Id", "")).lower()] = str(r.get("Item name", "") or "")
            workspaces[str(r.get("Workspace Id", "")).lower()] = str(
                r.get("Workspace name", "") or ""
            )
    except Exception:
        pass

    missing = [
        str(ws).lower() for ws in workspace_ids if not workspaces.get(str(ws).lower())
    ]
    # The REST fallback costs two calls per workspace, so it is bounded.
    for ws in missing[:100]:
        try:
            w = _base_api(request=f"/v1/workspaces/{ws}", client="fabric_sp").json()
            workspaces[ws] = w.get("displayName", "")
            for page in _base_api(
                request=f"/v1/workspaces/{ws}/items",
                uses_pagination=True,
                client="fabric_sp",
            ):
                for it in page.get("value", []):
                    items.setdefault(
                        str(it.get("id", "")).lower(), it.get("displayName", "")
                    )
        except Exception:
            continue

    return items, workspaces


@log
def list_capacity_consumption(
    capacity: Optional[str | UUID] = None,
    start_date: Optional[str | date] = None,
    end_date: Optional[str | date] = None,
    metrics_dataset: Optional[str | UUID] = None,
    metrics_workspace: Optional[str | UUID] = None,
) -> pd.DataFrame:
    """
    Returns the capacity units (CU) consumed per day, item and operation on a Fabric capacity.

    The data comes from the `Microsoft Fabric Capacity Metrics app <https://learn.microsoft.com/fabric/enterprise/metrics-app>`_
    semantic model (v40 or later), queried over XMLA so the result is not capped at 100,000 rows.

    Parameters
    ----------
    capacity : str | uuid.UUID, default=None
        The capacity name or ID.
        Defaults to None which resolves to the capacity of the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the capacity of the workspace of the notebook.
    start_date : str | datetime.date, default=None
        The first day (UTC) to return. Defaults to 13 days before ``end_date`` (14 days in total).
    end_date : str | datetime.date, default=None
        The last day (UTC) to return. Defaults to today.
    metrics_dataset : str | uuid.UUID, default=None
        The name or ID of the Capacity Metrics semantic model.
        Defaults to None which searches your workspaces for the 'Fabric Capacity Metrics' model.
    metrics_workspace : str | uuid.UUID, default=None
        The workspace of the Capacity Metrics semantic model.

    Returns
    -------
    pandas.DataFrame
        One row per day, item and operation, sorted by CU (s) descending.
    """

    capacity_id = _resolve_capacity(capacity)
    start, end = _date_range(start_date, end_date)
    dataset_id, workspace_id = _resolve_metrics_model(
        metrics_dataset, metrics_workspace
    )
    version = _detect_metrics_version(dataset_id, workspace_id)

    raw = _clean_columns(
        _evaluate(
            _consumption_dax(version, capacity_id, start, end), dataset_id, workspace_id
        )
    )
    if raw.empty:
        return _create_dataframe(columns=_CONSUMPTION_COLUMNS)

    item_names, workspace_names = _item_names(
        version,
        capacity_id,
        dataset_id,
        workspace_id,
        raw["Workspace Id"].dropna().astype(str).str.lower().unique(),
    )

    def num(name, kind=float):
        s = pd.to_numeric(raw.get(name), errors="coerce").fillna(0)
        return s.astype(kind)

    ws_ids = raw["Workspace Id"].astype(str).str.lower()
    item_ids = raw["Item Id"].astype(str).str.lower()
    df = pd.DataFrame(
        {
            "Capacity Id": capacity_id,
            "Date": pd.to_datetime(raw["Date"], errors="coerce"),
            "Workspace Id": ws_ids,
            "Workspace Name": ws_ids.map(workspace_names).fillna(""),
            "Item Id": item_ids,
            "Item Name": item_ids.map(item_names).fillna(""),
            "Item Kind": raw.get("Item Kind", pd.Series("", index=raw.index)).astype(
                str
            ),
            "Operation": raw.get(
                "Operation name", pd.Series("", index=raw.index)
            ).astype(str),
            "CU (s)": num("S_CU"),
            "Duration (s)": num("S_Dur"),
            "Throttling (min)": num("TH_M"),
            "Users": num("C_U", int),
            "Operations": num("C_O", int),
            "Successful Operations": num("C_SO", int),
            "Failed Operations": num("C_FO", int),
            "Rejected Operations": num("C_RO", int),
            "Cancelled Operations": num("C_CO", int),
            "Invalid Operations": num("C_IO", int),
        }
    )
    df.loc[df["Item Name"] == "", "Item Name"] = df["Item Id"]
    df.loc[df["Workspace Name"] == "", "Workspace Name"] = df["Workspace Id"]
    return df.sort_values("CU (s)", ascending=False).reset_index(drop=True)


@log
def list_throttled_operations(
    workspace: Optional[str | UUID] = None,
    hours: int = 24,
) -> pd.DataFrame:
    """
    Returns semantic model queries and refreshes which were delayed by capacity throttling.

    Uses `workspace monitoring <https://learn.microsoft.com/fabric/fundamentals/workspace-monitoring-overview>`_,
    which must be enabled on the workspace. A query or refresh was throttled when its 'ExecutionMetrics'
    event reports a ``capacityThrottlingMs`` value.

    Parameters
    ----------
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    hours : int, default=24
        How many hours of history to search.

    Returns
    -------
    pandas.DataFrame
        One row per throttled operation, with the time it was delayed for.
    """

    from sempy_labs._kusto import query_workspace_monitoring

    columns = {
        "Timestamp": "datetime",
        "Workspace Name": "string",
        "Item Name": "string",
        "Item Id": "string",
        "Operation": "string",
        "Executing User": "string",
        "Throttling (ms)": "int",
        "Duration (ms)": "int",
        "CPU Time (ms)": "int",
        "Operation Id": "string",
        "Text": "string",
    }

    hours = max(1, int(hours))
    query = f"""
let throttled =
    SemanticModelLogs
    | where Timestamp >= ago({hours}h)
    | where OperationName == "ExecutionMetrics"
    | extend EM = parse_json(EventText)
    | extend ThrottlingMs = tolong(EM.capacityThrottlingMs)
    | where ThrottlingMs > 0
    | project OperationId, ThrottlingMs;
SemanticModelLogs
| where Timestamp >= ago({hours}h)
| where OperationName in ("QueryEnd", "CommandEnd")
| join kind=inner throttled on OperationId
| project Timestamp, WorkspaceName, ItemName, ItemId, OperationName, ExecutingUser,
    ThrottlingMs, DurationMs, CpuTimeMs, OperationId, Text = substring(EventText, 0, 2000)
| order by ThrottlingMs desc
"""
    raw = query_workspace_monitoring(query=query, workspace=workspace)
    if raw is None or raw.empty:
        return _create_dataframe(columns=columns)

    df = pd.DataFrame(
        {
            "Timestamp": pd.to_datetime(
                raw["Timestamp"], errors="coerce", utc=True
            ).dt.tz_localize(None),
            "Workspace Name": raw.get("WorkspaceName"),
            "Item Name": raw.get("ItemName"),
            "Item Id": raw.get("ItemId"),
            "Operation": raw.get("OperationName"),
            "Executing User": raw.get("ExecutingUser"),
            "Throttling (ms)": pd.to_numeric(raw.get("ThrottlingMs"), errors="coerce")
            .fillna(0)
            .astype(int),
            "Duration (ms)": pd.to_numeric(raw.get("DurationMs"), errors="coerce")
            .fillna(0)
            .astype(int),
            "CPU Time (ms)": pd.to_numeric(raw.get("CpuTimeMs"), errors="coerce")
            .fillna(0)
            .astype(int),
            "Operation Id": raw.get("OperationId"),
            "Text": raw.get("Text"),
        }
    )
    return df


# --------------------------------------------------------------------------- #
# Analysis (pure functions over the dataframes above)
# --------------------------------------------------------------------------- #
def _utilization_summary(util: pd.DataFrame) -> dict:
    if util is None or util.empty:
        return {
            "timepoints": 0,
            "avg": 0.0,
            "p95": 0.0,
            "peak": 0.0,
            "delay_tp": 0,
            "irej_tp": 0,
            "brej_tp": 0,
            "throttled_minutes": 0.0,
            "max_carry": 0.0,
            "background_share": 0.0,
        }

    total = util["Total %"].fillna(0)
    delay = util["Interactive Delay %"].fillna(0) > _THROTTLE_THRESHOLD
    irej = util["Interactive Rejection %"].fillna(0) > _THROTTLE_THRESHOLD
    brej = util["Background Rejection %"].fillna(0) > _THROTTLE_THRESHOLD
    any_throttle = delay | irej | brej
    bg = util["Background %"].fillna(0).sum()
    fg = util["Interactive %"].fillna(0).sum()
    return {
        "timepoints": int(len(util)),
        "avg": float(total.mean()),
        "p95": float(total.quantile(0.95)),
        "peak": float(total.max()),
        "delay_tp": int(delay.sum()),
        "irej_tp": int(irej.sum()),
        "brej_tp": int(brej.sum()),
        "throttled_minutes": float(any_throttle.sum() * _TIMEPOINT_SECONDS / 60.0),
        "max_carry": float(util["Carry Forward %"].fillna(0).max()),
        "background_share": float(bg / (bg + fg)) if (bg + fg) > 0 else 0.0,
    }


def _throttling_windows(util: pd.DataFrame) -> pd.DataFrame:
    """Contiguous runs of timepoints in which any throttling threshold was exceeded."""

    columns = {
        "Start": "datetime",
        "End": "datetime",
        "Duration (min)": "float",
        "Kind": "string",
        "Peak Total %": "float",
        "Peak Interactive Delay %": "float",
        "Peak Interactive Rejection %": "float",
        "Peak Background Rejection %": "float",
    }
    if util is None or util.empty:
        return _create_dataframe(columns=columns)

    u = util.sort_values("Timepoint").reset_index(drop=True)
    flag = (
        (u["Interactive Delay %"].fillna(0) > _THROTTLE_THRESHOLD)
        | (u["Interactive Rejection %"].fillna(0) > _THROTTLE_THRESHOLD)
        | (u["Background Rejection %"].fillna(0) > _THROTTLE_THRESHOLD)
    )
    if not flag.any():
        return _create_dataframe(columns=columns)

    gap = u["Timepoint"].diff() > pd.Timedelta(seconds=_TIMEPOINT_SECONDS * 2)
    run_id = ((flag != flag.shift()) | gap).cumsum()
    rows = []
    for _, g in u[flag].groupby(run_id[flag]):
        brej = g["Background Rejection %"].max()
        irej = g["Interactive Rejection %"].max()
        if brej > _THROTTLE_THRESHOLD:
            kind = "Background rejection"
        elif irej > _THROTTLE_THRESHOLD:
            kind = "Interactive rejection"
        else:
            kind = "Interactive delay"
        start = g["Timepoint"].min()
        end = g["Timepoint"].max() + pd.Timedelta(seconds=_TIMEPOINT_SECONDS)
        rows.append(
            {
                "Start": start,
                "End": end,
                "Duration (min)": (end - start).total_seconds() / 60.0,
                "Kind": kind,
                "Peak Total %": g["Total %"].max(),
                "Peak Interactive Delay %": g["Interactive Delay %"].max(),
                "Peak Interactive Rejection %": irej,
                "Peak Background Rejection %": brej,
            }
        )
    return pd.DataFrame(rows, columns=list(columns))


def _top_contributors(
    consumption: pd.DataFrame, days: Optional[List[date]] = None, top: int = 25
) -> pd.DataFrame:
    columns = {
        "Workspace Name": "string",
        "Item Name": "string",
        "Item Kind": "string",
        "Item Id": "string",
        "Workspace Id": "string",
        "Top Operation": "string",
        "CU (s)": "float",
        "% of CU": "float",
        "Throttling (min)": "float",
        "Rejected Operations": "int",
        "Failed Operations": "int",
    }
    if consumption is None or consumption.empty:
        return _create_dataframe(columns=columns)

    c = consumption
    if days:
        day_set = {pd.Timestamp(d).normalize() for d in days}
        c = c[pd.to_datetime(c["Date"]).dt.normalize().isin(day_set)]
    if c.empty:
        return _create_dataframe(columns=columns)

    total = c["CU (s)"].sum()
    keys = ["Workspace Id", "Workspace Name", "Item Id", "Item Name", "Item Kind"]
    grouped = (
        c.groupby(keys, dropna=False)
        .agg(
            {
                "CU (s)": "sum",
                "Throttling (min)": "sum",
                "Rejected Operations": "sum",
                "Failed Operations": "sum",
            }
        )
        .reset_index()
    )
    top_op = (
        c.groupby(["Item Id", "Operation"])["CU (s)"]
        .sum()
        .reset_index()
        .sort_values("CU (s)", ascending=False)
        .drop_duplicates("Item Id")
        .set_index("Item Id")["Operation"]
    )
    grouped["Top Operation"] = grouped["Item Id"].map(top_op).fillna("")
    grouped["% of CU"] = grouped["CU (s)"] / total * 100.0 if total else 0.0
    grouped = grouped.sort_values("CU (s)", ascending=False).head(top)
    return grouped[list(columns)].reset_index(drop=True)


_KIND_GUIDANCE = (
    (
        ("semanticmodel", "dataset"),
        "Run the Semantic Model BPA and Vertipaq Analyzer on it; reduce refresh frequency or use incremental "
        "refresh for refresh-heavy models, and use the DAX Perf Optimizer when queries dominate.",
    ),
    (
        ("notebook", "sparkjobdefinition", "lakehouse", "environment"),
        "Right-size Spark sessions (node size / autoscale), reuse high-concurrency sessions, stop idle sessions "
        "and consider Autoscale Billing for Spark to move Spark off the shared capacity.",
    ),
    (
        ("dataflow",),
        "Enable fast copy / disable staging where possible, or move heavy transformations to a pipeline copy "
        "activity or a notebook.",
    ),
    (
        ("warehouse", "sqlendpoint", "sqlanalyticsendpoint", "sqldatabase"),
        "Review the most expensive queries in queryinsights, keep statistics current and avoid SELECT * over "
        "wide tables.",
    ),
    (
        ("pipeline", "datapipeline", "copyjob"),
        "Lower copy activity parallelism / DIUs, avoid polling loops and run large loads off-peak.",
    ),
    (
        ("eventhouse", "kqldatabase", "eventstream", "reflex", "activator"),
        "Review always-on / minimum consumption settings and the event throughput of this item.",
    ),
    (
        ("report", "dashboard", "paginatedreport"),
        "Reduce visuals per page and heavy visuals, and tune the underlying semantic model's DAX.",
    ),
)


def _kind_guidance(kind: str) -> str:
    k = str(kind or "").lower().replace(" ", "")
    for keys, text in _KIND_GUIDANCE:
        if any(key in k for key in keys):
            return text
    return "Review how often this item runs and whether its workload can be reduced or moved off-peak."


def _idle_hours_per_week(util: pd.DataFrame, idle_pct: float = 5.0) -> float:
    """Average hours per week in which the capacity is effectively idle."""

    if util is None or util.empty:
        return 0.0
    u = util.dropna(subset=["Timepoint"])
    ts = pd.to_datetime(u["Timepoint"])
    profile = (
        u.assign(_dow=ts.dt.dayofweek, _hour=ts.dt.hour)
        .groupby(["_dow", "_hour"])["Total %"]
        .mean()
    )
    return float((profile < idle_pct).sum())


def _build_recommendations(
    capacity_name: str,
    capacity_id: str,
    sku: str,
    sku_cu: Optional[int],
    util: pd.DataFrame,
    consumption: pd.DataFrame,
    prices: dict,
    period_days: int,
    surge_protection_enabled: Optional[bool] = None,
) -> List[dict]:
    """The capacity optimization rule engine. Returns a list of recommendation dicts."""

    recs: List[dict] = []
    s = _utilization_summary(util)
    payg = float(prices.get("PAYG Per CU Hour", 0) or 0)
    reserved = float(prices.get("Reserved Per CU Hour", 0) or 0)
    if not sku_cu and util is not None and not util.empty:
        sku_cu_seconds = util["SKU CU (s)"].dropna()
        if not sku_cu_seconds.empty:
            sku_cu = int(round(sku_cu_seconds.median() / _TIMEPOINT_SECONDS)) or None
    monthly_cost = (sku_cu or 0) * _HOURS_PER_MONTH * payg

    def add(severity, category, title, details, savings=None, action="", item=None):
        recs.append(
            {
                "Capacity Name": capacity_name,
                "Capacity Id": capacity_id,
                "Severity": severity,
                "Category": category,
                "Recommendation": title,
                "Details": details,
                "Estimated Monthly Savings": (
                    round(float(savings), 2) if savings else 0.0
                ),
                "Action": action,
                "Workspace Id": (item or {}).get("Workspace Id", ""),
                "Item Id": (item or {}).get("Item Id", ""),
            }
        )

    if s["timepoints"] == 0:
        add(
            "Info",
            "Data",
            "No utilization data was found for this capacity",
            "The capacity may have been paused for the whole period, or the Capacity Metrics app has no data for it.",
        )
        return recs

    throttled_pct = (
        (s["delay_tp"] + s["irej_tp"] + s["brej_tp"]) / max(1, s["timepoints"]) * 100
    )

    # --- Throttling -----------------------------------------------------
    if s["brej_tp"] or s["irej_tp"]:
        add(
            "High",
            "Throttling",
            "Requests were rejected because the capacity was overloaded",
            f"{s['irej_tp']:,} timepoints had interactive rejection and {s['brej_tp']:,} had background rejection "
            f"(peak smoothed utilization {s['peak']:.0f}%). Users saw errors and jobs failed.",
            action="Optimize the top contributors below, stagger background jobs and enable surge protection; "
            "scale up temporarily to burn down the carry-forward faster.",
        )
    elif s["delay_tp"]:
        add(
            "High" if throttled_pct > 1 else "Medium",
            "Throttling",
            "Interactive operations were delayed by throttling",
            f"Interactive delay was active for {s['throttled_minutes']:.0f} minutes ({s['delay_tp']:,} timepoints). "
            "Report users experienced slower visuals.",
            action="Reduce the top consumers' load during business hours or schedule background jobs off-peak.",
        )

    if (
        s["brej_tp"] or s["delay_tp"] or s["irej_tp"]
    ) and surge_protection_enabled is False:
        add(
            "Medium",
            "Throttling",
            "Enable surge protection",
            "Surge protection is disabled. It limits background jobs once background utilization passes a "
            "threshold, protecting interactive users from being throttled.",
            action="sempy_labs.surge_protection.update_capacity_surge_protection(...)",
        )

    # --- Sizing ---------------------------------------------------------
    if sku_cu and (s["p95"] > 85 or throttled_pct > 1):
        title = (
            f"Capacity is running hot (P95 utilization {s['p95']:.0f}%)"
            if s["p95"] > 85
            else f"Throttling recurs ({throttled_pct:.1f}% of timepoints); the capacity needs more headroom"
        )
        add(
            "High",
            "Sizing",
            title,
            f"Sustained utilization leaves no headroom on {sku or 'this SKU'}. Optimizing the top consumers is "
            f"cheaper than scaling; otherwise scale to F{sku_cu * 2}.",
            savings=-monthly_cost if monthly_cost else None,
            action=f"Optimize top items, or scale to F{sku_cu * 2}.",
        )
    elif (
        sku_cu
        and _next_sku_down(sku_cu)
        and s["p95"] < 40
        and s["peak"] < 80
        and not (s["delay_tp"] or s["irej_tp"] or s["brej_tp"])
    ):
        lower = _next_sku_down(sku_cu)
        add(
            "Medium",
            "Sizing",
            f"Downsize from F{sku_cu} to F{lower}",
            f"P95 utilization was {s['p95']:.0f}% and the peak {s['peak']:.0f}% over {period_days} days, so "
            f"F{lower} would run at roughly P95 {s['p95'] * 2:.0f}% / peak {s['peak'] * 2:.0f}%.",
            savings=monthly_cost / 2,
            action=f"sempy_labs.capacity.update_fabric_capacity(capacity=..., sku='F{lower}')",
        )

    # --- Idle time ------------------------------------------------------
    idle_hours = _idle_hours_per_week(util)
    if sku_cu and idle_hours >= 20:
        savings = idle_hours * (_HOURS_PER_MONTH / 168.0) * sku_cu * payg
        add(
            "Medium",
            "Cost",
            f"Pause the capacity during ~{idle_hours:.0f} idle hours per week",
            "Utilization stays below 5% in these hours of the week (typically nights / weekends). Pausing a "
            "pay-as-you-go capacity stops billing; any carry-forward is billed when it pauses.",
            savings=savings,
            action="Schedule sempy_labs.capacity.suspend_fabric_capacity / resume_fabric_capacity.",
        )

    # --- Reservation ------------------------------------------------------
    expected_tp = period_days * 24 * 3600 / _TIMEPOINT_SECONDS
    uptime = s["timepoints"] / expected_tp if expected_tp else 0
    if sku_cu and reserved and payg > reserved and uptime >= 0.9 and idle_hours < 20:
        add(
            "Low",
            "Cost",
            "Buy a 1-year capacity reservation (if billed pay-as-you-go)",
            f"The capacity ran {uptime * 100:.0f}% of the period. A reservation costs "
            f"{reserved:.3f} vs {payg:.3f} {prices.get('Currency', 'USD')} per CU-hour pay-as-you-go.",
            savings=(payg - reserved) * sku_cu * _HOURS_PER_MONTH,
            action="Purchase a Fabric capacity reservation in the Azure portal.",
        )

    # --- Items ------------------------------------------------------------
    if consumption is not None and not consumption.empty:
        total_cu = consumption["CU (s)"].sum()
        days_in_data = max(1, period_days)

        def monthly_item_cost(cu_seconds: float) -> float:
            return cu_seconds / 3600.0 * payg * (_HOURS_PER_MONTH / 24.0) / days_in_data

        top = _top_contributors(consumption, top=10)
        for _, r in top.iterrows():
            share = float(r["% of CU"])
            if share < 15:
                continue
            item = r.to_dict()
            add(
                "High" if share >= 30 else "Medium",
                "Optimization",
                f"'{r['Item Name']}' ({r['Item Kind']}) accounts for {share:.0f}% of the CU consumed",
                f"Workspace '{r['Workspace Name']}', mostly '{r['Top Operation']}'. Savings assume a 30% "
                "reduction of its consumption.",
                savings=0.3 * monthly_item_cost(float(r["CU (s)"])),
                action=_kind_guidance(r["Item Kind"]),
                item=item,
            )

        per_item = (
            consumption.groupby(
                ["Workspace Id", "Workspace Name", "Item Id", "Item Name", "Item Kind"]
            )[["CU (s)", "Operations", "Failed Operations", "Cancelled Operations"]]
            .sum()
            .reset_index()
        )
        for _, r in per_item.iterrows():
            ops = r["Operations"]
            bad = r["Failed Operations"] + r["Cancelled Operations"]
            share = r["CU (s)"] / total_cu * 100 if total_cu else 0
            if ops and bad / ops >= 0.2 and share >= 1:
                add(
                    "Medium",
                    "Reliability",
                    f"'{r['Item Name']}' fails or is cancelled in {bad / ops * 100:.0f}% of its operations",
                    f"{int(bad):,} of {int(ops):,} operations failed or were cancelled; the CU they consumed "
                    "was wasted.",
                    savings=bad / ops * monthly_item_cost(float(r["CU (s)"])),
                    action="Fix the root cause of the failures (see the item's run history).",
                    item=r.to_dict(),
                )

        refreshes = consumption[
            consumption["Operation"].str.contains("refresh", case=False, na=False)
            & consumption["Item Kind"].str.contains(
                "semantic|dataset", case=False, na=False
            )
        ]
        if not refreshes.empty:
            per_model = (
                refreshes.groupby(
                    [
                        "Workspace Id",
                        "Workspace Name",
                        "Item Id",
                        "Item Name",
                        "Item Kind",
                    ]
                )
                .agg({"Operations": "sum", "CU (s)": "sum", "Date": "nunique"})
                .reset_index()
            )
            for _, r in per_model.iterrows():
                per_day = r["Operations"] / max(1, r["Date"])
                if per_day > 48:
                    add(
                        "Medium",
                        "Scheduling",
                        f"'{r['Item Name']}' refreshes {per_day:.0f} times per day",
                        "Refreshing more often than every 30 minutes rarely matches how often the source data "
                        "changes. Consider incremental refresh, Direct Lake or a lower frequency.",
                        action="Review the refresh schedule in the Refresh Manager.",
                        item=r.to_dict(),
                    )

    if s["background_share"] > 0.8 and (s["p95"] > 70 or s["delay_tp"]):
        add(
            "Medium",
            "Scheduling",
            f"Background jobs make up {s['background_share'] * 100:.0f}% of the load",
            "Background operations are smoothed over 24 hours, so they set a high floor for interactive users. "
            "Spread refreshes, pipelines and notebooks evenly over the day and remove redundant runs.",
            action="Stagger the schedules of the top background items.",
        )

    if not recs:
        add(
            "Info",
            "Health",
            "No issues found",
            f"P95 utilization was {s['p95']:.0f}% with no throttling over {period_days} days.",
        )

    order = {"High": 0, "Medium": 1, "Low": 2, "Info": 3}
    recs.sort(
        key=lambda r: (order.get(r["Severity"], 9), -r["Estimated Monthly Savings"])
    )
    return recs


_RECOMMENDATION_COLUMNS = {
    "Capacity Name": "string",
    "Capacity Id": "string",
    "Severity": "string",
    "Category": "string",
    "Recommendation": "string",
    "Details": "string",
    "Estimated Monthly Savings": "float",
    "Action": "string",
    "Workspace Id": "string",
    "Item Id": "string",
}


def _surge_protection_enabled(capacity_id: str) -> Optional[bool]:
    try:
        from sempy_labs.surge_protection import get_capacity_surge_protection

        df = get_capacity_surge_protection(capacity=capacity_id)
        if df.empty:
            return None
        state = str(df.iloc[0].get("State") or "").lower()
        if not state:
            return None
        return state == "enabled"
    except Exception:
        return None


@log
def diagnose_capacity_throttling(
    capacity: Optional[str | UUID] = None,
    start_date: Optional[str | date] = None,
    end_date: Optional[str | date] = None,
    metrics_dataset: Optional[str | UUID] = None,
    metrics_workspace: Optional[str | UUID] = None,
    monitoring_workspaces: Optional[str | UUID | List[str | UUID]] = None,
    utilization: Optional[pd.DataFrame] = None,
    consumption: Optional[pd.DataFrame] = None,
) -> Dict[str, pd.DataFrame]:
    """
    Finds when a Fabric capacity was throttled and what caused it.

    Throttling windows are found in the smoothed utilization of the
    `Microsoft Fabric Capacity Metrics app <https://learn.microsoft.com/fabric/enterprise/metrics-app>`_
    and matched with the items which consumed the most capacity on those days. When workspace monitoring
    is enabled on ``monitoring_workspaces``, the individual throttled semantic model operations are added.

    Parameters
    ----------
    capacity : str | uuid.UUID, default=None
        The capacity name or ID.
        Defaults to None which resolves to the capacity of the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the capacity of the workspace of the notebook.
    start_date : str | datetime.date, default=None
        The first day (UTC) to analyze. Defaults to 13 days before ``end_date`` (14 days in total).
    end_date : str | datetime.date, default=None
        The last day (UTC) to analyze. Defaults to today.
    metrics_dataset : str | uuid.UUID, default=None
        The name or ID of the Capacity Metrics semantic model.
        Defaults to None which searches your workspaces for the 'Fabric Capacity Metrics' model.
    metrics_workspace : str | uuid.UUID, default=None
        The workspace of the Capacity Metrics semantic model.
    monitoring_workspaces : str | uuid.UUID | typing.List[str | uuid.UUID], default=None
        Workspaces with workspace monitoring enabled, searched for throttled semantic model operations.
    utilization : pandas.DataFrame, default=None
        A result of :func:`list_capacity_utilization` to analyze instead of querying it again.
    consumption : pandas.DataFrame, default=None
        A result of :func:`list_capacity_consumption` to analyze instead of querying it again.

    Returns
    -------
    dict[str, pandas.DataFrame]
        'summary' (one row), 'windows' (throttling windows), 'contributors' (top items on the throttled days,
        or the whole period when there was no throttling) and 'throttled_operations'.
    """

    capacity_id = _resolve_capacity(capacity)
    start, end = _date_range(start_date, end_date)
    if utilization is None:
        utilization = list_capacity_utilization(
            capacity=capacity_id,
            start_date=start,
            end_date=end,
            metrics_dataset=metrics_dataset,
            metrics_workspace=metrics_workspace,
        )
    if consumption is None:
        consumption = list_capacity_consumption(
            capacity=capacity_id,
            start_date=start,
            end_date=end,
            metrics_dataset=metrics_dataset,
            metrics_workspace=metrics_workspace,
        )

    s = _utilization_summary(utilization)
    windows = _throttling_windows(utilization)
    throttled_days = (
        sorted({pd.Timestamp(t).date() for t in windows["Start"]})
        if not windows.empty
        else None
    )
    contributors = _top_contributors(consumption, days=throttled_days)

    if s["irej_tp"] or s["brej_tp"]:
        status = "Rejecting"
    elif s["delay_tp"]:
        status = "Throttled"
    elif s["p95"] > 85:
        status = "At risk"
    else:
        status = "Healthy"

    summary = pd.DataFrame(
        [
            {
                "Capacity Id": capacity_id,
                "Start Date": pd.Timestamp(start),
                "End Date": pd.Timestamp(end),
                "Status": status,
                "Timepoints": s["timepoints"],
                "Average %": round(s["avg"], 2),
                "P95 %": round(s["p95"], 2),
                "Peak %": round(s["peak"], 2),
                "Interactive Delay Timepoints": s["delay_tp"],
                "Interactive Rejection Timepoints": s["irej_tp"],
                "Background Rejection Timepoints": s["brej_tp"],
                "Throttled Minutes": round(s["throttled_minutes"], 1),
                "Max Carry Forward %": round(s["max_carry"], 2),
                "Background Share %": round(s["background_share"] * 100, 1),
            }
        ]
    )

    ops = []
    if monitoring_workspaces:
        if not isinstance(monitoring_workspaces, (list, tuple, set)):
            monitoring_workspaces = [monitoring_workspaces]
        hours = int((datetime.now(timezone.utc).date() - start).days + 1) * 24
        for ws in monitoring_workspaces:
            try:
                ops.append(list_throttled_operations(workspace=ws, hours=hours))
            except Exception as e:
                print(
                    f"{icons.warning} Workspace monitoring could not be queried for '{ws}': {e}"
                )
    throttled_operations = (
        pd.concat(ops, ignore_index=True)
        if ops
        else _create_dataframe(
            columns={
                "Timestamp": "datetime",
                "Workspace Name": "string",
                "Item Name": "string",
                "Operation": "string",
                "Throttling (ms)": "int",
            }
        )
    )

    return {
        "summary": summary,
        "windows": windows,
        "contributors": contributors,
        "throttled_operations": throttled_operations,
    }


def _price_for(capacity_info: dict, price_per_cu_hour, region, currency) -> dict:
    from sempy_labs.capacity._pricing import get_fabric_cu_price

    prices = get_fabric_cu_price(
        region=region or capacity_info.get("region"), currency=currency
    )
    if price_per_cu_hour is not None:
        prices = dict(prices)
        prices["PAYG Per CU Hour"] = float(price_per_cu_hour)
        prices["Source"] = "User supplied"
        if prices["Reserved Per CU Hour"] >= prices["PAYG Per CU Hour"]:
            prices["Reserved Per CU Hour"] = 0.0
    return prices


@log
def get_capacity_recommendations(
    capacity: Optional[str | UUID | List[str | UUID]] = None,
    start_date: Optional[str | date] = None,
    end_date: Optional[str | date] = None,
    price_per_cu_hour: Optional[float] = None,
    currency: str = "USD",
    metrics_dataset: Optional[str | UUID] = None,
    metrics_workspace: Optional[str | UUID] = None,
) -> pd.DataFrame:
    """
    Recommends how to optimize the cost and performance of one or more Fabric capacities.

    Analyzes utilization and per-item consumption from the
    `Microsoft Fabric Capacity Metrics app <https://learn.microsoft.com/fabric/enterprise/metrics-app>`_ and checks:

    * throttling / rejections and whether surge protection is enabled,
    * right-sizing (scale down when P95 utilization is low, scale up / optimize when it is high),
    * recurring idle hours which could be saved by pausing the capacity,
    * whether a 1-year reservation would be cheaper than pay-as-you-go,
    * the items which consume the most capacity (with item-type specific guidance),
    * items whose failed / cancelled operations waste capacity,
    * semantic models which refresh more often than every 30 minutes,
    * background-heavy load which should be spread over the day,
    * and, when several capacities are passed, under-used capacities which could be consolidated.

    Savings are estimated from list prices (see :func:`get_fabric_cu_price`) and are indicative only.

    Parameters
    ----------
    capacity : str | uuid.UUID | typing.List[str | uuid.UUID], default=None
        The capacity name(s) or ID(s).
        Defaults to None which resolves to the capacity of the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the capacity of the workspace of the notebook.
    start_date : str | datetime.date, default=None
        The first day (UTC) to analyze. Defaults to 13 days before ``end_date`` (14 days in total).
    end_date : str | datetime.date, default=None
        The last day (UTC) to analyze. Defaults to today.
    price_per_cu_hour : float, default=None
        Your price per CU-hour. Defaults to None which uses the pay-as-you-go list price of the capacity's region.
    currency : str, default="USD"
        The currency of the estimated savings.
    metrics_dataset : str | uuid.UUID, default=None
        The name or ID of the Capacity Metrics semantic model.
        Defaults to None which searches your workspaces for the 'Fabric Capacity Metrics' model.
    metrics_workspace : str | uuid.UUID, default=None
        The workspace of the Capacity Metrics semantic model.

    Returns
    -------
    pandas.DataFrame
        One row per recommendation, ordered by severity and estimated monthly savings.
    """

    capacities = capacity if isinstance(capacity, (list, tuple, set)) else [capacity]
    start, end = _date_range(start_date, end_date)
    period_days = (end - start).days + 1

    all_recs = []
    summaries = []
    for cap in capacities:
        capacity_id = _resolve_capacity(cap)
        info = _capacity_info(capacity_id)
        prices = _price_for(info, price_per_cu_hour, None, currency)
        util = list_capacity_utilization(
            capacity=capacity_id,
            start_date=start,
            end_date=end,
            metrics_dataset=metrics_dataset,
            metrics_workspace=metrics_workspace,
        )
        cons = list_capacity_consumption(
            capacity=capacity_id,
            start_date=start,
            end_date=end,
            metrics_dataset=metrics_dataset,
            metrics_workspace=metrics_workspace,
        )
        all_recs.extend(
            _build_recommendations(
                capacity_name=info["name"],
                capacity_id=capacity_id,
                sku=info["sku"],
                sku_cu=info["cu"],
                util=util,
                consumption=cons,
                prices=prices,
                period_days=period_days,
                surge_protection_enabled=_surge_protection_enabled(capacity_id),
            )
        )
        summaries.append(
            {"info": info, "summary": _utilization_summary(util), "prices": prices}
        )

    all_recs.extend(_consolidation_recommendations(summaries))

    if not all_recs:
        return _create_dataframe(columns=_RECOMMENDATION_COLUMNS)
    return pd.DataFrame(all_recs, columns=list(_RECOMMENDATION_COLUMNS))


def _consolidation_recommendations(summaries: List[dict]) -> List[dict]:
    """Suggests merging under-used capacities which share a region."""

    recs = []
    by_region: Dict[str, List[dict]] = {}
    for s in summaries:
        if (
            s["info"].get("cu")
            and s["summary"]["timepoints"]
            and s["summary"]["p95"] < 30
        ):
            by_region.setdefault(str(s["info"].get("region", "")).lower(), []).append(s)

    for region, caps in by_region.items():
        if len(caps) < 2:
            continue
        caps.sort(key=lambda c: -c["info"]["cu"])
        names = ", ".join(c["info"]["name"] for c in caps)
        combined_load = sum(c["summary"]["p95"] / 100.0 * c["info"]["cu"] for c in caps)
        keep = caps[0]
        payg = float(keep["prices"].get("PAYG Per CU Hour", 0) or 0)
        freed_cu = sum(c["info"]["cu"] for c in caps[1:])
        if combined_load > keep["info"]["cu"] * 0.7:
            continue
        recs.append(
            {
                "Capacity Name": names,
                "Capacity Id": ", ".join(c["info"]["id"] for c in caps),
                "Severity": "Medium",
                "Category": "Cost",
                "Recommendation": f"Consolidate {len(caps)} under-used capacities in {region or 'the same region'}",
                "Details": f"Their combined P95 load (~{combined_load:.0f} CU) fits in '{keep['info']['name']}' "
                f"(F{keep['info']['cu']}) with headroom.",
                "Estimated Monthly Savings": round(
                    freed_cu * _HOURS_PER_MONTH * payg, 2
                ),
                "Action": "Move the workspaces with sempy_labs.assign_workspace_to_capacity, then pause or delete "
                "the emptied capacities.",
                "Workspace Id": "",
                "Item Id": "",
            }
        )
    return recs


def _workspace_groups(group_by: str) -> Dict[str, Tuple[str, str]]:
    """Maps workspace id -> (group id, group name) for 'domain' / 'tag' showback (Fabric admin only)."""

    mapping: Dict[str, Tuple[str, str]] = {}
    domain_names = {}
    if group_by == "domain":
        try:
            response = _base_api(request="/v1/admin/domains", client="fabric_sp").json()
            domain_names = {
                str(d.get("id", "")).lower(): d.get("displayName", "")
                for d in response.get("domains", response.get("value", []))
            }
        except Exception:
            domain_names = {}

    for page in _base_api(
        request="/v1/admin/workspaces", uses_pagination=True, client="fabric_sp"
    ):
        for w in page.get("workspaces", page.get("value", [])):
            wid = str(w.get("id", "")).lower()
            if group_by == "domain":
                did = str(w.get("domainId") or "").lower()
                mapping[wid] = (did, domain_names.get(did, did) if did else "No domain")
            else:
                tags = w.get("tags") or []
                if tags:
                    t = tags[0]
                    mapping[wid] = (
                        str(t.get("id", "")),
                        ", ".join(x.get("displayName", "") for x in tags),
                    )
                else:
                    mapping[wid] = ("", "No tag")
    return mapping


@log
def capacity_showback(
    capacity: Optional[str | UUID] = None,
    start_date: Optional[str | date] = None,
    end_date: Optional[str | date] = None,
    group_by: str = "workspace",
    price_per_cu_hour: Optional[float] = None,
    currency: str = "USD",
    metrics_dataset: Optional[str | UUID] = None,
    metrics_workspace: Optional[str | UUID] = None,
    consumption: Optional[pd.DataFrame] = None,
) -> pd.DataFrame:
    """
    Attributes the cost of a Fabric capacity to workspaces, items, item types, operations, domains or tags.

    Two costs are returned per group:

    * 'Consumed Cost' - the CU-hours the group consumed, priced per CU-hour.
    * 'Allocated Cost' - the cost of the capacity for the period (including idle time), split by each group's
      share of the consumed CUs. Use this to charge back the full capacity bill.

    Parameters
    ----------
    capacity : str | uuid.UUID, default=None
        The capacity name or ID.
        Defaults to None which resolves to the capacity of the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the capacity of the workspace of the notebook.
    start_date : str | datetime.date, default=None
        The first day (UTC) to include. Defaults to 13 days before ``end_date`` (14 days in total).
    end_date : str | datetime.date, default=None
        The last day (UTC) to include. Defaults to today.
    group_by : str, default="workspace"
        One of 'workspace', 'item', 'item_kind', 'operation', 'domain' or 'tag'.
        'domain' and 'tag' require Fabric administrator permissions.
    price_per_cu_hour : float, default=None
        Your price per CU-hour. Defaults to None which uses the pay-as-you-go list price of the capacity's region.
    currency : str, default="USD"
        The currency of the costs.
    metrics_dataset : str | uuid.UUID, default=None
        The name or ID of the Capacity Metrics semantic model.
        Defaults to None which searches your workspaces for the 'Fabric Capacity Metrics' model.
    metrics_workspace : str | uuid.UUID, default=None
        The workspace of the Capacity Metrics semantic model.
    consumption : pandas.DataFrame, default=None
        A result of :func:`list_capacity_consumption` to use instead of querying it again.

    Returns
    -------
    pandas.DataFrame
        One row per group, sorted by consumption.
    """

    group_by = str(group_by or "workspace").lower()
    valid = ("workspace", "item", "item_kind", "operation", "domain", "tag")
    if group_by not in valid:
        raise ValueError(
            f"{icons.red_dot} Invalid group_by '{group_by}'. Valid options: {', '.join(valid)}."
        )

    capacity_id = _resolve_capacity(capacity)
    start, end = _date_range(start_date, end_date)
    info = _capacity_info(capacity_id)
    prices = _price_for(info, price_per_cu_hour, None, currency)
    price = float(prices["PAYG Per CU Hour"])

    if consumption is None:
        consumption = list_capacity_consumption(
            capacity=capacity_id,
            start_date=start,
            end_date=end,
            metrics_dataset=metrics_dataset,
            metrics_workspace=metrics_workspace,
        )

    columns = {
        "Group Id": "string",
        "Group Name": "string",
        "CU (s)": "float",
        "CU Hours": "float",
        "% of Consumption": "float",
        "Consumed Cost": "float",
        "Allocated Cost": "float",
        "Currency": "string",
    }
    if consumption is None or consumption.empty:
        return _create_dataframe(columns=columns)

    c = consumption.copy()
    if group_by == "workspace":
        c["Group Id"], c["Group Name"] = c["Workspace Id"], c["Workspace Name"]
    elif group_by == "item":
        c["Group Id"] = c["Item Id"]
        c["Group Name"] = c["Workspace Name"] + " / " + c["Item Name"]
    elif group_by == "item_kind":
        c["Group Id"], c["Group Name"] = c["Item Kind"], c["Item Kind"]
    elif group_by == "operation":
        c["Group Id"], c["Group Name"] = c["Operation"], c["Operation"]
    else:
        try:
            mapping = _workspace_groups(group_by)
        except Exception:
            print(
                f"{icons.warning} Grouping by {group_by} requires Fabric administrator permissions; "
                "costs are shown as 'Unknown'."
            )
            mapping = {}
        ws = c["Workspace Id"].astype(str).str.lower()
        c["Group Id"] = ws.map(lambda w: mapping.get(w, ("", ""))[0])
        c["Group Name"] = ws.map(lambda w: mapping.get(w, ("", "Unknown"))[1])

    g = (
        c.groupby(["Group Id", "Group Name"], dropna=False)["CU (s)"]
        .sum()
        .reset_index()
    )
    total = g["CU (s)"].sum()
    hours = ((end - start).days + 1) * 24
    capacity_cost = (info.get("cu") or 0) * hours * price
    g["CU Hours"] = g["CU (s)"] / 3600.0
    g["% of Consumption"] = g["CU (s)"] / total * 100.0 if total else 0.0
    g["Consumed Cost"] = (g["CU Hours"] * price).round(2)
    g["Allocated Cost"] = (
        (g["CU (s)"] / total * capacity_cost).round(2)
        if total and capacity_cost
        else np.nan
    )
    g["Currency"] = prices["Currency"]
    return g.sort_values("CU (s)", ascending=False)[list(columns)].reset_index(
        drop=True
    )


@log
def save_capacity_metrics_history(
    capacity: Optional[str | UUID] = None,
    days: int = 3,
    lakehouse: Optional[str | UUID] = None,
    workspace: Optional[str | UUID] = None,
    table_prefix: str = "capacity",
    metrics_dataset: Optional[str | UUID] = None,
    metrics_workspace: Optional[str | UUID] = None,
):
    """
    Appends the latest capacity utilization and consumption to delta tables, keeping history beyond the 14 days
    the Capacity Metrics app retains.

    Rows already in the tables are skipped, so the function can run on a schedule (e.g. a daily notebook)
    with overlapping ``days``. Writes the '<prefix>_utilization' (one row per timepoint) and
    '<prefix>_consumption' (one row per day, item and operation) tables. The current, incomplete day is not saved.

    Parameters
    ----------
    capacity : str | uuid.UUID, default=None
        The capacity name or ID.
        Defaults to None which resolves to the capacity of the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the capacity of the workspace of the notebook.
    days : int, default=3
        How many complete days (ending yesterday, UTC) to save. At most 14.
    lakehouse : str | uuid.UUID, default=None
        The Fabric lakehouse name or ID used to store the tables.
        Defaults to None which resolves to the lakehouse attached to the notebook.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID used by the lakehouse.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    table_prefix : str, default="capacity"
        The prefix of the delta table names (e.g. 'capacity' writes 'capacity_utilization').
    metrics_dataset : str | uuid.UUID, default=None
        The name or ID of the Capacity Metrics semantic model.
        Defaults to None which searches your workspaces for the 'Fabric Capacity Metrics' model.
    metrics_workspace : str | uuid.UUID, default=None
        The workspace of the Capacity Metrics semantic model.
    """

    capacity_id = _resolve_capacity(capacity)
    days = max(1, min(14, int(days)))
    end = datetime.now(timezone.utc).date() - timedelta(days=1)
    start = end - timedelta(days=days - 1)

    util = list_capacity_utilization(
        capacity=capacity_id,
        start_date=start,
        end_date=end,
        metrics_dataset=metrics_dataset,
        metrics_workspace=metrics_workspace,
    )
    cons = list_capacity_consumption(
        capacity=capacity_id,
        start_date=start,
        end_date=end,
        metrics_dataset=metrics_dataset,
        metrics_workspace=metrics_workspace,
    )

    _save_history(util, cons, lakehouse, workspace, table_prefix)


def _table_name(prefix: Optional[str], name: str) -> str:
    prefix = str(prefix or "").strip("_")
    return f"{prefix}_{name}" if prefix else name


def _save_history(
    util: pd.DataFrame,
    cons: pd.DataFrame,
    lakehouse=None,
    workspace=None,
    table_prefix: str = "capacity",
) -> Dict[str, int]:
    """Appends the rows which are not in the history tables yet; returns the rows written per table."""

    from sempy_labs._helper_functions import save_as_delta_table

    written: Dict[str, int] = {}
    for name, df, keys in (
        (_table_name(table_prefix, "utilization"), util, ["Capacity Id", "Timepoint"]),
        (
            _table_name(table_prefix, "consumption"),
            cons,
            ["Capacity Id", "Date", "Item Id", "Operation"],
        ),
    ):
        written[name] = 0
        if df is None or df.empty:
            print(f"{icons.info} No rows to save to the '{name}' table.")
            continue
        df = df.copy()
        df.columns = [re.sub(r"[^0-9a-zA-Z]+", "_", c).strip("_") for c in df.columns]
        key_cols = [re.sub(r"[^0-9a-zA-Z]+", "_", k).strip("_") for k in keys]
        existing = _existing_keys(name, key_cols, lakehouse, workspace)
        if existing is not None and not existing.empty:
            df = _anti_join(df, existing, key_cols)
        if df.empty:
            print(f"{icons.info} The '{name}' table is already up to date.")
            continue
        save_as_delta_table(
            dataframe=df,
            delta_table_name=name,
            write_mode="append",
            merge_schema=True,
            lakehouse=lakehouse,
            workspace=workspace,
        )
        written[name] = len(df)
    return written


def _normalize_keys(df: pd.DataFrame, keys: List[str]) -> pd.DataFrame:
    out = pd.DataFrame(index=df.index)
    for k in keys:
        s = df[k]
        if k in ("Timepoint", "Date"):
            out[k] = pd.to_datetime(s, errors="coerce").astype("datetime64[ns]")
        else:
            out[k] = s.astype(str).str.lower()
    return out


def _anti_join(
    df: pd.DataFrame, existing: pd.DataFrame, keys: List[str]
) -> pd.DataFrame:
    left = _normalize_keys(df, keys)
    right = _normalize_keys(existing, keys).drop_duplicates()
    merged = left.merge(right, on=keys, how="left", indicator=True)
    keep = (merged["_merge"] == "left_only").to_numpy()
    return df[keep].reset_index(drop=True)


def _existing_keys(
    table: str, keys: List[str], lakehouse, workspace
) -> Optional[pd.DataFrame]:
    """Reads the key columns of an existing history table, or None when it does not exist yet."""

    from sempy_labs._helper_functions import (
        _read_delta_table,
        create_abfss_path,
        resolve_lakehouse_name_and_id,
    )

    try:
        _, workspace_id = resolve_workspace_name_and_id(workspace)
        _, lakehouse_id = resolve_lakehouse_name_and_id(lakehouse, workspace_id)
        path = create_abfss_path(lakehouse_id, workspace_id, table)
        df = _read_delta_table(path, columns=keys)
        if not isinstance(df, pd.DataFrame):
            df = df.select(*keys).toPandas()
        return df
    except Exception:
        return None
