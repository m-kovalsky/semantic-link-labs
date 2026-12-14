"""Capacity Analyzer: an interactive view of a Fabric capacity's utilization, throttling, top consumers,
cost showback and optimization recommendations."""

from datetime import datetime, timedelta, timezone
from typing import Optional
from uuid import UUID

import pandas as pd
from sempy._utils._log import log

from sempy_labs.capacity import _metrics as _m


def _records(df: Optional[pd.DataFrame], limit: Optional[int] = None) -> list:
    """JSON-safe records (timestamps as ISO strings, NaN as None)."""

    if df is None or df.empty:
        return []
    out = df.head(limit) if limit else df
    out = out.copy()
    for c in out.columns:
        if pd.api.types.is_datetime64_any_dtype(out[c]):
            out[c] = out[c].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    out = out.astype(object).where(pd.notna(out), None)
    return out.to_dict(orient="records")


def _series(util: pd.DataFrame) -> dict:
    """5-minute (peak) series for the utilization chart."""

    if util is None or util.empty:
        return {"x": []}
    u = util.set_index(pd.to_datetime(util["Timepoint"])).sort_index()
    cols = {
        "total": "Total %",
        "background": "Background %",
        "delay": "Interactive Delay %",
        "rejection": "Interactive Rejection %",
    }
    r = u[list(cols.values())].resample("5min").max()
    return {
        "x": [t.strftime("%Y-%m-%dT%H:%M:%SZ") for t in r.index],
        **{
            k: [None if pd.isna(v) else round(float(v), 2) for v in r[c]]
            for k, c in cols.items()
        },
    }


def _list_capacities() -> list:
    from sempy_labs._helper_functions import _base_api

    caps = []
    for c in (
        _base_api(request="/v1/capacities", client="fabric_sp").json().get("value", [])
    ):
        caps.append(
            {
                "id": str(c.get("id", "")).lower(),
                "name": c.get("displayName", ""),
                "sku": c.get("sku", ""),
                "region": c.get("region", ""),
                "state": c.get("state", ""),
            }
        )
    caps.sort(key=lambda c: c["name"].lower())
    return caps


@log
def capacity_analyzer(
    capacity: Optional[str | UUID] = None,
    metrics_dataset: Optional[str | UUID] = None,
    metrics_workspace: Optional[str | UUID] = None,
    dark_mode: bool = False,
):
    """
    Opens the interactive Capacity Analyzer for a Fabric capacity.

    Shows the capacity's smoothed utilization and throttling, the items consuming the most capacity, a cost
    showback by workspace / item / domain / tag, and prioritized recommendations to optimize cost and
    performance (right-sizing, pausing idle hours, reservations, surge protection, scheduling and per-item
    tuning). Utilization history can be saved to a lakehouse to keep more than the 14 days the Capacity
    Metrics app retains.

    Requires the `Microsoft Fabric Capacity Metrics app <https://learn.microsoft.com/fabric/enterprise/metrics-app>`_
    (v40 or later). Utilization can alternatively be read from capacity overview events stored in an eventhouse,
    and throttled semantic model operations from workspace monitoring.

    Parameters
    ----------
    capacity : str | uuid.UUID, default=None
        The capacity name or ID to open.
        Defaults to None which resolves to the capacity of the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the capacity of the workspace of the notebook.
    metrics_dataset : str | uuid.UUID, default=None
        The name or ID of the Capacity Metrics semantic model.
        Defaults to None which searches your workspaces for the 'Fabric Capacity Metrics' model.
    metrics_workspace : str | uuid.UUID, default=None
        The workspace of the Capacity Metrics semantic model.
    dark_mode : bool, default=False
        If True, renders with a dark color theme.
    """

    try:
        import anywidget
        import traitlets
    except ImportError as e:
        raise ImportError(
            "The 'capacity_analyzer' function requires the 'anywidget' package. "
            "Install it with: pip install anywidget"
        ) from e

    from IPython.display import display
    from sempy_labs._ui_components import StepRunner

    try:
        initial_capacity = _m._resolve_capacity(capacity)
    except Exception:
        initial_capacity = ""

    class CapacityAnalyzerWidget(anywidget.AnyWidget):
        _esm = _WIDGET_JS
        _css = _WIDGET_CSS

        dark_mode = traitlets.Bool(False).tag(sync=True)
        capacities = traitlets.List().tag(sync=True)
        capacity_id = traitlets.Unicode("").tag(sync=True)
        screen = traitlets.Unicode("setup").tag(sync=True)
        progress = traitlets.Dict().tag(sync=True)
        results = traitlets.Dict().tag(sync=True)
        showback = traitlets.Dict().tag(sync=True)
        status = traitlets.Dict().tag(sync=True)
        busy = traitlets.Bool(False).tag(sync=True)
        pending_action = traitlets.Dict().tag(sync=True)
        run = traitlets.Int(0).tag(sync=True)
        action_done = traitlets.Int(0).tag(sync=True)

    widget = CapacityAnalyzerWidget(
        dark_mode=bool(dark_mode), capacity_id=initial_capacity
    )
    runner = StepRunner(widget)
    state: dict = {}

    def _analysis_steps(cfg: dict) -> list:
        capacity_id = str(cfg.get("capacity_id") or "")
        if not capacity_id:
            raise ValueError("Select a capacity.")
        days = max(1, min(14, int(cfg.get("days") or 7)))
        end = datetime.now(timezone.utc).date()
        start = end - timedelta(days=days - 1)
        source = cfg.get("source") or "metrics_app"
        monitoring = [
            w.strip()
            for w in str(cfg.get("monitoring_workspaces") or "").split(",")
            if w.strip()
        ]
        price = cfg.get("price")
        price = float(price) if price not in (None, "") else None

        state.clear()
        state.update(
            capacity_id=capacity_id,
            start=start,
            end=end,
            days=days,
            price=price,
            util=None,
            cons=None,
            ops=[],
            warnings=[],
            frames=[],
            model=None,
        )

        def locate_model():
            try:
                state["model"] = _m._resolve_metrics_model(
                    metrics_dataset, metrics_workspace
                )
                _m._detect_metrics_version(*state["model"])
            except Exception as e:
                state["model"] = None
                if source == "metrics_app":
                    raise
                state["warnings"].append(
                    f"Item-level consumption is unavailable without the Capacity Metrics app: {e}"
                )

        steps = [("Locating the Capacity Metrics semantic model", locate_model)]

        if source == "events":

            def read_events():
                state["util"] = _m._events_utilization(
                    capacity_id,
                    start,
                    end,
                    cfg.get("eventhouse_database"),
                    cfg.get("eventhouse_workspace") or None,
                    cfg.get("events_table") or "CapacityOverviewEvents",
                )

            steps.append(("Reading capacity overview events", read_events))
        else:
            for i in range(days):
                day = start + timedelta(days=i)

                def read_day(day=day):
                    ds, ws = state["model"]
                    df = _m._metrics_utilization(capacity_id, day, day, ds, ws)
                    if not df.empty:
                        state["frames"].append(df)

                steps.append((f"Reading utilization for {day.isoformat()}", read_day))

        def read_consumption():
            if not state["model"]:
                return
            ds, ws = state["model"]
            state["cons"] = _m.list_capacity_consumption(
                capacity=capacity_id,
                start_date=start,
                end_date=end,
                metrics_dataset=ds,
                metrics_workspace=ws,
            )

        steps.append(("Reading item consumption", read_consumption))

        for w in monitoring:

            def read_ops(w=w):
                try:
                    state["ops"].append(
                        _m.list_throttled_operations(workspace=w, hours=days * 24)
                    )
                except Exception as e:
                    state["warnings"].append(
                        f"Workspace monitoring could not be queried for '{w}': {e}"
                    )

            steps.append((f"Reading throttled operations in '{w}'", read_ops))

        def read_context():
            state["info"] = _m._capacity_info(capacity_id)
            state["prices"] = _m._price_for(state["info"], price, None, "USD")
            state["surge"] = _m._surge_protection_enabled(capacity_id)

        steps.append(("Checking SKU, prices and surge protection", read_context))
        return steps

    def _finish():
        util = state.get("util")
        if util is None:
            frames = state.get("frames") or []
            util = (
                pd.concat(frames, ignore_index=True).sort_values("Timepoint")
                if frames
                else _m._create_dataframe(columns=_m._UTILIZATION_COLUMNS)
            )
        state["util"] = util
        cons = state.get("cons")
        info, prices = state["info"], state["prices"]

        s = _m._utilization_summary(util)
        windows = _m._throttling_windows(util)
        days_t = (
            sorted({pd.Timestamp(t).date() for t in windows["Start"]})
            if not windows.empty
            else None
        )
        recs = _m._build_recommendations(
            capacity_name=info["name"],
            capacity_id=state["capacity_id"],
            sku=info["sku"],
            sku_cu=info["cu"],
            util=util,
            consumption=cons,
            prices=prices,
            period_days=state["days"],
            surge_protection_enabled=state.get("surge"),
        )
        ops = pd.concat(state["ops"], ignore_index=True) if state["ops"] else None
        cu = info.get("cu")
        monthly_cost = (
            (cu or 0) * _m._HOURS_PER_MONTH * float(prices["PAYG Per CU Hour"])
        )

        widget.results = {
            "capacity": {
                "id": state["capacity_id"],
                "name": info["name"],
                "sku": info["sku"],
                "region": info["region"],
                "cu": cu,
            },
            "period": {
                "start": state["start"].isoformat(),
                "end": state["end"].isoformat(),
                "days": state["days"],
            },
            "summary": {
                k: (round(v, 2) if isinstance(v, float) else v) for k, v in s.items()
            },
            "monthly_cost": round(monthly_cost, 2),
            "savings": round(
                sum(max(0.0, r["Estimated Monthly Savings"]) for r in recs), 2
            ),
            "prices": prices,
            "surge": state.get("surge"),
            "series": _series(util),
            "windows": _records(windows),
            "contributors": _records(_m._top_contributors(cons, days=days_t, top=50)),
            "consumers": _records(_m._top_contributors(cons, top=200)),
            "recommendations": recs,
            "throttled_operations": _records(ops, 500),
            "warnings": state["warnings"],
            "has_consumption": cons is not None and not cons.empty,
        }
        widget.showback = {}
        widget.screen = "results"
        _showback("workspace")

    def _showback(group_by: str):
        cons = state.get("cons")
        if cons is None or cons.empty:
            widget.showback = {"group_by": group_by, "rows": []}
            return
        df = _m.capacity_showback(
            capacity=state["capacity_id"],
            start_date=state["start"],
            end_date=state["end"],
            group_by=group_by,
            price_per_cu_hour=state.get("price"),
            consumption=cons,
        )
        widget.showback = {"group_by": group_by, "rows": _records(df)}

    def _handle(action: dict):
        act = action.get("action")
        if act == "list_capacities":
            widget.capacities = _list_capacities()
        elif act == "analyze":
            widget.status = {}
            widget.screen = "running"
            runner.start(_analysis_steps(action.get("config") or {}), on_done=_finish)
        elif act == "step":
            runner.step(action.get("job"))
            if (widget.progress or {}).get("error"):
                widget.status = {"kind": "error", "message": widget.progress["error"]}
                widget.screen = "setup"
        elif act == "cancel":
            runner.cancel(action.get("job"))
            widget.screen = "setup"
        elif act == "showback":
            _showback(str(action.get("group_by") or "workspace"))
        elif act == "save_history":
            written = _m._save_history(
                state.get("util"),
                state.get("cons"),
                lakehouse=action.get("lakehouse") or None,
                workspace=action.get("workspace") or None,
                table_prefix=action.get("prefix") or "capacity",
            )
            total = sum(written.values())
            widget.status = {
                "kind": "success",
                "message": f"Saved {total:,} new rows ("
                + ", ".join(f"{k}: {v:,}" for k, v in written.items())
                + ").",
            }
        elif act == "enable_surge":
            from sempy_labs.surge_protection import update_capacity_surge_protection

            update_capacity_surge_protection(
                capacity=state["capacity_id"],
                enabled=True,
                rejection_threshold=int(action.get("rejection") or 80),
                recovery_threshold=int(action.get("recovery") or 60),
            )
            state["surge"] = True
            res = dict(widget.results)
            res["surge"] = True
            widget.results = res
            widget.status = {"kind": "success", "message": "Surge protection enabled."}

    def _on_run(_change):
        widget.busy = True
        try:
            _handle(dict(widget.pending_action or {}))
        except Exception as e:
            widget.status = {"kind": "error", "message": str(e)}
        finally:
            widget.busy = False
            widget.action_done = widget.action_done + 1

    widget.observe(_on_run, names=["run"])
    display(widget)


_WIDGET_CSS = """
.slls-cap {
    __LIGHT__
    font-family: -apple-system, BlinkMacSystemFont, "SF Pro Display", "SF Pro Text", "Helvetica Neue", Helvetica, Arial, sans-serif;
    -webkit-font-smoothing: antialiased;
    -moz-osx-font-smoothing: grayscale;
    color: var(--ui-text);
    background: var(--ui-bg);
    border: 1px solid var(--ui-border);
    border-radius: 16px;
    box-shadow: var(--ui-shadow-lg);
    box-sizing: border-box;
    width: 100%;
    max-width: 1180px;
    padding: 20px 24px 14px 24px;
    font-size: 13px;
}
@media (prefers-color-scheme: dark) { .slls-cap.slls-cap-auto { __DARK__ } }
.slls-cap.slls-cap-dark { __DARK__ }
.slls-cap * { box-sizing: border-box; }
.slls-cap.slls-cap-fs {
    position: fixed; inset: 0; z-index: 2147483000; width: 100vw; height: 100vh; max-width: none;
    margin: 0; border: none; border-radius: 0; box-shadow: none; overflow: auto;
}
.slls-cap.slls-cap-fs .sl-a-tablewrap { max-height: calc(100vh - 360px); }
.slls-cap .cap-body { margin-top: 18px; }
.slls-cap .cap-actions { display: flex; gap: 8px; justify-content: flex-end; margin-top: 18px; }
.slls-cap .cap-rec { border: 1px solid var(--ui-border); border-radius: 12px; padding: 12px 14px; margin-bottom: 10px; background: var(--ui-bg); }
.slls-cap .cap-rec-top { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
.slls-cap .cap-rec-title { font-weight: 600; font-size: 13.5px; flex: 1 1 260px; }
.slls-cap .cap-rec-save { font-variant-numeric: tabular-nums; color: var(--ui-accent); font-weight: 600; white-space: nowrap; }
.slls-cap .cap-rec-cat { font-size: 11.5px; color: var(--ui-text-tertiary); }
.slls-cap .cap-rec-details { color: var(--ui-text-secondary); margin-top: 6px; line-height: 1.45; }
.slls-cap .cap-rec-action { margin-top: 6px; font-size: 12.5px; color: var(--ui-text); }
.slls-cap .cap-rec-action code { font-size: 12px; background: var(--ui-surface-2); padding: 1px 5px; border-radius: 4px; }
.slls-cap .cap-picker { max-width: 460px; }
.slls-cap .cap-success { border: 1px solid var(--ui-border); background: var(--ui-accent-soft); color: var(--ui-text); border-radius: 8px; padding: 10px 12px; margin: 10px 0; }
__SEARCH_SELECT_CSS__
"""

_WIDGET_JS = r"""
__SEARCH_SELECT_JS__
__ANALYTICS_JS__

function render({ model, el }) {
    const root = document.createElement("div");
    root.className = "slls-cap";
    el.appendChild(root);
    const IC = { title: `__IC_TITLE__`, swap: `__IC_SWAP__`, reload: `__IC_REFRESH__`, sun: `__IC_SUN__`, moon: `__IC_MOON__`,
        fs: `__IC_FS__`, fsx: `__IC_FSX__`, play: `__IC_PLAY__`, download: `__IC_DOWNLOAD__`, save: `__IC_SAVE__` };
    const ATTR = `__SLLS_ATTRIBUTION__`;

    let fsMode = false, tab = "recommendations", cancelled = false, picker = null;
    let cfg = { days: 7, source: "metrics_app", eventhouse_database: "", eventhouse_workspace: "",
        events_table: "CapacityOverviewEvents", monitoring_workspaces: "", price: "" };

    function applyTheme() {
        root.classList.remove("slls-cap-dark", "slls-cap-auto");
        const dm = model.get("dark_mode");
        if (dm === true) root.classList.add("slls-cap-dark");
        else if (dm === null || dm === undefined) root.classList.add("slls-cap-auto");
    }
    applyTheme();
    model.on("change:dark_mode", applyTheme);

    let queue = [], inFlight = false;
    function dispatch(payload) { queue.push(payload); pump(); }
    function pump() {
        if (inFlight || !queue.length) return;
        inFlight = true;
        model.set("pending_action", queue.shift());
        model.set("run", (model.get("run") || 0) + 1);
        model.save_changes();
    }
    model.on("change:action_done", () => { inFlight = false; pump(); });

    function capacity() {
        const id = model.get("capacity_id");
        return (model.get("capacities") || []).find((c) => c.id === id) || null;
    }

    function header(subtitle, extra) {
        const d = model.get("dark_mode") === true;
        return '<div class="sl-header"><span class="sl-title-icon">' + IC.title + '</span><div class="sl-titlewrap">' +
            '<div class="sl-title-row"><div class="sl-title">Capacity Analyzer</div>' + (extra || "") + "</div>" +
            (subtitle ? '<div class="sl-subtitle">' + subtitle + "</div>" : "") + '</div><div class="sl-head-spacer"></div>' +
            '<button type="button" class="sl-theme-btn" data-r="fs" title="' + (fsMode ? "Exit full screen" : "Toggle full screen") + '">' + (fsMode ? IC.fsx : IC.fs) + "</button>" +
            '<button type="button" class="sl-theme-btn" data-r="theme" title="' + (d ? "Switch to light mode" : "Switch to dark mode") + '">' + (d ? IC.sun : IC.moon) + "</button></div>";
    }
    function wireHeader() {
        const t = root.querySelector('[data-r="theme"]');
        if (t) t.addEventListener("click", () => { model.set("dark_mode", !(model.get("dark_mode") === true)); model.save_changes(); applyTheme(); route(); });
        const f = root.querySelector('[data-r="fs"]');
        if (f) f.addEventListener("click", () => setFs(!fsMode));
        const sw = root.querySelector('[data-r="swap"]');
        if (sw) sw.addEventListener("click", () => { model.set("screen", "setup"); model.save_changes(); route(); });
    }
    function setFs(on) {
        fsMode = on;
        root.classList.toggle("slls-cap-fs", on);
        try {
            if (on) { const rq = root.requestFullscreen || root.webkitRequestFullscreen; if (rq) { const p = rq.call(root); if (p && p.catch) p.catch(() => {}); } }
            else if (document.fullscreenElement) { const p = document.exitFullscreen(); if (p && p.catch) p.catch(() => {}); }
        } catch (e) { /* the CSS overlay handles it */ }
        route();
    }
    document.addEventListener("fullscreenchange", () => { if (!document.fullscreenElement && fsMode) { fsMode = false; root.classList.remove("slls-cap-fs"); route(); } });

    function statusHtml() {
        const s = model.get("status") || {};
        if (!s.message) return "";
        return '<div class="' + (s.kind === "error" ? "sl-a-alert" : "cap-success") + '">' + sllsEsc(s.message) + "</div>";
    }

    // ---------------- Setup ----------------
    function renderSetup() {
        const c = capacity();
        root.innerHTML = header(c ? "<b>" + sllsEsc(c.name) + "</b><span class='sl-sep'>\u00b7</span>" + sllsEsc(c.sku) + " \u00b7 " + sllsEsc(c.region) : "Select a capacity to analyze") +
            '<div class="cap-body">' + statusHtml() +
            '<div class="sl-a-section">Capacity</div><div class="cap-picker-row" style="display:flex;gap:8px;align-items:center">' +
            '<div class="cap-picker" style="flex:1"></div><button type="button" class="sl-reload-btn" data-r="reload" title="Reload capacities">' + IC.reload + "</button></div>" +
            '<div class="sl-a-section">Period and sources</div><div class="sl-a-grid2">' +
            '<label class="sl-a-field">Period<select data-f="days">' + [1, 3, 7, 14].map((d) => '<option value="' + d + '"' + (cfg.days === d ? " selected" : "") + ">Last " + d +
                " day" + (d > 1 ? "s" : "") + "</option>").join("") + "</select></label>" +
            '<div class="sl-a-field">Utilization source<div class="sl-a-seg"><button type="button" data-src="metrics_app" class="' +
                (cfg.source === "metrics_app" ? "sl-a-active" : "") + '">Capacity Metrics app</button>' +
            '<button type="button" data-src="events" class="' + (cfg.source === "events" ? "sl-a-active" : "") + '">Capacity events</button></div></div>' +
            '<label class="sl-a-field">Price per CU-hour (optional)<input type="number" step="0.001" min="0" data-f="price" placeholder="List price of the region" value="' +
                sllsEsc(cfg.price) + '"></label></div>' +
            (cfg.source === "events" ? '<div class="sl-a-grid2" style="margin-top:12px">' +
                '<label class="sl-a-field">KQL database<input data-f="eventhouse_database" value="' + sllsEsc(cfg.eventhouse_database) + '" placeholder="Name or ID"></label>' +
                '<label class="sl-a-field">KQL database workspace<input data-f="eventhouse_workspace" value="' + sllsEsc(cfg.eventhouse_workspace) +
                    '" placeholder="Defaults to this workspace"></label>' +
                '<label class="sl-a-field">Events table<input data-f="events_table" value="' + sllsEsc(cfg.events_table) + '"></label></div>' +
                '<div class="sl-a-note">Route <b>Fabric capacity overview events</b> from the Real-Time hub into this table with an eventstream. ' +
                "Item-level consumption still comes from the Capacity Metrics app when it is installed.</div>" : "") +
            '<div class="sl-a-grid2" style="margin-top:12px"><label class="sl-a-field">Workspace monitoring workspaces (optional, comma separated)' +
                '<input data-f="monitoring_workspaces" value="' + sllsEsc(cfg.monitoring_workspaces) +
                '" placeholder="Lists the semantic model operations which were throttled"></label></div>' +
            '<div class="cap-actions">' + (model.get("results") && model.get("results").capacity ? '<button type="button" class="sl-a-btn" data-r="back">Back to results</button>' : "") +
            '<button type="button" class="sl-a-btn sl-a-primary" data-r="analyze"' + (model.get("capacity_id") ? "" : " disabled") + ">" + IC.play + "Analyze</button></div></div>" +
            ATTR;
        wireHeader();
        if (!picker) {
            picker = createSearchSelect({ placeholder: "Select a capacity\u2026", searchPlaceholder: "Filter capacities\u2026", ariaLabel: "Capacity",
                emptyLabel: "Loading capacities\u2026", onChange: (o) => { model.set("capacity_id", o ? o.value : ""); model.save_changes(); renderSetup(); } });
        }
        root.querySelector(".cap-picker").appendChild(picker.el);
        picker.setOptions((model.get("capacities") || []).map((c) => ({ value: c.id, label: c.name + " (" + c.sku + ")" })), model.get("capacity_id"));
        if (!(model.get("capacities") || []).length) picker.setEmptyLabel(model.get("busy") ? "Loading capacities\u2026" : "No capacities found");
        root.querySelectorAll("[data-f]").forEach((inp) => inp.addEventListener("change", () => {
            cfg[inp.dataset.f] = inp.dataset.f === "days" ? Number(inp.value) : inp.value;
        }));
        root.querySelectorAll("[data-src]").forEach((b) => b.addEventListener("click", () => { cfg.source = b.dataset.src; renderSetup(); }));
        root.querySelector('[data-r="reload"]').addEventListener("click", (e) => { e.currentTarget.classList.add("sl-spinning"); dispatch({ action: "list_capacities" }); });
        const back = root.querySelector('[data-r="back"]');
        if (back) back.addEventListener("click", () => { model.set("screen", "results"); model.save_changes(); route(); });
        root.querySelector('[data-r="analyze"]').addEventListener("click", () => {
            cancelled = false;
            model.set("status", {});
            dispatch({ action: "analyze", config: Object.assign({}, cfg, { capacity_id: model.get("capacity_id") }) });
        });
    }

    // ---------------- Running ----------------
    function renderRunning() {
        const c = capacity();
        root.innerHTML = header(c ? "<b>" + sllsEsc(c.name) + "</b>" : "") + '<div class="cap-body"><div class="cap-prog"></div></div>' + ATTR;
        wireHeader();
        const p = model.get("progress") || {};
        sllsProgress(root.querySelector(".cap-prog"), p, () => { cancelled = true; dispatch({ action: "cancel", job: p.job }); });
    }
    model.on("change:progress", () => {
        const p = model.get("progress") || {};
        if (!p.done && !cancelled) dispatch({ action: "step", job: p.job });
        if (model.get("screen") === "running") renderRunning();
    });

    // ---------------- Results ----------------
    function renderResults() {
        const r = model.get("results") || {};
        const c = r.capacity || {}, s = r.summary || {}, p = r.prices || {};
        const cur = p.Currency || "USD";
        root.innerHTML = header("<b>" + sllsEsc(c.name) + "</b><span class='sl-sep'>\u00b7</span>" + sllsEsc(c.sku) + " \u00b7 " + sllsEsc(c.region) +
            " \u00b7 " + sllsEsc(r.period.start) + " \u2013 " + sllsEsc(r.period.end),
            '<button type="button" class="sl-change-btn" data-r="swap" title="Change capacity / settings">' + IC.swap + "</button>") +
            '<div class="cap-body">' + statusHtml() + (r.warnings || []).map((w) => '<div class="sl-a-note">' + sllsEsc(w) + "</div>").join("") +
            '<div class="cap-cards"></div><div class="cap-tabs"></div><div class="cap-tab"></div></div>' + ATTR;
        wireHeader();
        const throttled = (s.delay_tp || 0) + (s.irej_tp || 0) + (s.brej_tp || 0);
        const recs = r.recommendations || [];
        sllsCards(root.querySelector(".cap-cards"), [
            { label: "Status", value: s.irej_tp || s.brej_tp ? "Rejecting" : s.delay_tp ? "Throttled" : s.p95 > 85 ? "At risk" : "Healthy",
              tone: s.irej_tp || s.brej_tp ? "bad" : s.delay_tp || s.p95 > 85 ? "warn" : "ok" },
            { label: "P95 utilization", value: sllsFmtPct(s.p95), sub: "Peak " + sllsFmtPct(s.peak) + " \u00b7 avg " + sllsFmtPct(s.avg) },
            { label: "Throttled", value: sllsFmtNum(s.throttled_minutes, 0) + " min", sub: sllsFmtNum(throttled) + " timepoints", tone: throttled ? "bad" : "" },
            { label: "Monthly list cost", value: r.monthly_cost ? sllsFmtMoney(r.monthly_cost, cur) : "n/a", sub: sllsFmtNum(p["PAYG Per CU Hour"], 3) + " " + cur + " / CU-hour", title: p.Source },
            { label: "Potential savings", value: sllsFmtMoney(r.savings, cur) + "/mo", sub: recs.length + " recommendation" + (recs.length === 1 ? "" : "s"), tone: r.savings > 0 ? "ok" : "" },
        ]);
        const tabs = [
            { key: "recommendations", label: "Recommendations", count: recs.length },
            { key: "utilization", label: "Utilization" },
            { key: "throttling", label: "Throttling", count: (r.windows || []).length },
            { key: "consumers", label: "Top consumers", count: (r.consumers || []).length },
            { key: "showback", label: "Showback" },
            { key: "history", label: "History" },
        ];
        sllsTabs(root.querySelector(".cap-tabs"), tabs, tab, (k) => { tab = k; renderResults(); });
        const box = root.querySelector(".cap-tab");
        if (tab === "recommendations") renderRecs(box, r, cur);
        else if (tab === "utilization") renderUtil(box, r);
        else if (tab === "throttling") renderThrottling(box, r);
        else if (tab === "consumers") renderConsumers(box, r);
        else if (tab === "showback") renderShowback(box, r, cur);
        else renderHistory(box);
    }

    function renderRecs(box, r, cur) {
        const recs = r.recommendations || [];
        box.innerHTML = recs.map((x, i) =>
            '<div class="cap-rec"><div class="cap-rec-top">' + sllsPill(x.Severity) + '<div class="cap-rec-title">' + sllsEsc(x.Recommendation) +
            '</div><span class="cap-rec-cat">' + sllsEsc(x.Category) + "</span>" +
            (x["Estimated Monthly Savings"] > 0 ? '<span class="cap-rec-save">' + sllsFmtMoney(x["Estimated Monthly Savings"], cur) + "/mo</span>" : "") + "</div>" +
            '<div class="cap-rec-details">' + sllsEsc(x.Details) + "</div>" +
            (x.Action ? '<div class="cap-rec-action"><b>Action:</b> ' + (/^sempy_labs\./.test(x.Action) ? "<code>" + sllsEsc(x.Action) + "</code>" : sllsEsc(x.Action)) + "</div>" : "") +
            (x.Recommendation === "Enable surge protection" && r.surge !== true
                ? '<div style="margin-top:8px"><button type="button" class="sl-a-btn sl-a-primary" data-r="surge">' +
                    "Enable surge protection (reject at 80%, recover at 60%)</button></div>"
                : "") +
            "</div>").join("") +
            '<div class="sl-a-note">Savings are estimates based on ' + sllsEsc((r.prices || {}).Source || "list prices") + " and do not include negotiated discounts.</div>";
        const sb = box.querySelector('[data-r="surge"]');
        if (sb) sb.addEventListener("click", () => {
            if (window.confirm("Enable surge protection on this capacity? Background jobs are rejected while 24-hour background utilization is above 80%.")) {
                dispatch({ action: "enable_surge", rejection: 80, recovery: 60 });
            }
        });
    }

    function renderUtil(box, r) {
        const sr = r.series || {};
        box.innerHTML = '<div class="cap-chart1"></div><div class="sl-a-section">Throttling thresholds</div><div class="cap-chart2"></div>' +
            '<div class="sl-a-note">Utilization is smoothed: interactive work is spread over 5\u201364 minutes and background work over 24 hours. ' +
            "Interactive delay starts when the next 10 minutes are over 100%, interactive rejection when the next hour is, " +
            "and background rejection when the next 24 hours are. Times are UTC; each point is the 5-minute peak.</div>";
        sllsLineChart(box.querySelector(".cap-chart1"), { x: sr.x, unit: "%", ref: 100, refLabel: "100% of the SKU", label: "Capacity utilization",
            series: [{ label: "Total %", values: sr.total }, { label: "Background %", values: sr.background }],
            bands: (r.windows || []).map((w) => ({ start: w.Start, end: w.End })) });
        sllsLineChart(box.querySelector(".cap-chart2"), { x: sr.x, unit: "%", ref: 100, refLabel: "Throttling threshold", height: 180, label: "Throttling",
            series: [{ label: "Interactive delay %", values: sr.delay }, { label: "Interactive rejection %", values: sr.rejection }] });
    }

    function renderThrottling(box, r) {
        box.innerHTML = '<div class="sl-a-section">Throttling windows</div><div class="cap-w"></div>' +
            '<div class="sl-a-section">Top contributors' + ((r.windows || []).length ? " on the throttled days" : "") + '</div><div class="cap-c"></div>' +
            ((r.throttled_operations || []).length ? '<div class="sl-a-section">Throttled semantic model operations (workspace monitoring)</div><div class="cap-o"></div>' : "");
        sllsDataTable(box.querySelector(".cap-w"), { rows: r.windows || [], search: false, emptyText: "No throttling in this period.",
            columns: [{ key: "Start", label: "Start (UTC)", type: "date" }, { key: "End", label: "End (UTC)", type: "date" }, { key: "Duration (min)", type: "num", digits: 1 },
                { key: "Kind" }, { key: "Peak Total %", type: "pct" }, { key: "Peak Interactive Delay %", type: "pct" },
                { key: "Peak Interactive Rejection %", type: "pct" }, { key: "Peak Background Rejection %", type: "pct" }] });
        sllsDataTable(box.querySelector(".cap-c"), { rows: r.contributors || [], sortKey: "CU (s)",
            emptyText: r.has_consumption ? "No consumption data." : "Item-level consumption requires the Capacity Metrics app.",
            columns: itemColumns() });
        const o = box.querySelector(".cap-o");
        if (o) sllsDataTable(o, { rows: r.throttled_operations, sortKey: "Throttling (ms)",
            columns: [{ key: "Timestamp", type: "date" }, { key: "Workspace Name", label: "Workspace" }, { key: "Item Name", label: "Semantic model" }, { key: "Operation" },
                { key: "Executing User", label: "User" }, { key: "Throttling (ms)", type: "num" }, { key: "Duration (ms)", type: "num" },
                { key: "Text", type: "wrap", render: (v) => sllsEsc(String(v || "").slice(0, 300)) }] });
    }
    function itemColumns() {
        return [{ key: "Workspace Name", label: "Workspace" }, { key: "Item Name", label: "Item" }, { key: "Item Kind", label: "Type" },
            { key: "Top Operation" }, { key: "CU (s)", type: "num" }, { key: "% of CU", type: "pct" }, { key: "Throttling (min)", type: "num", digits: 1 },
            { key: "Rejected Operations", label: "Rejected", type: "num" }, { key: "Failed Operations", label: "Failed", type: "num" }];
    }
    function renderConsumers(box, r) {
        sllsDataTable(box, { rows: r.consumers || [], sortKey: "CU (s)", searchPlaceholder: "Filter items\u2026",
            emptyText: r.has_consumption ? "No consumption data." : "Item-level consumption requires the Capacity Metrics app.", columns: itemColumns(),
            toolbarHtml: '<button type="button" class="sl-a-btn" data-r="csv">' + IC.download + "CSV</button>" });
        box.querySelector('[data-r="csv"]').addEventListener("click", () => sllsDownloadCsv("capacity_consumers.csv", itemColumns().map((c) => c.key), r.consumers || []));
    }

    let showbackRequested = null;
    function renderShowback(box, r, cur) {
        const sb = model.get("showback") || {};
        if (showbackRequested && sb.group_by === showbackRequested) showbackRequested = null;
        const showbackGroup = showbackRequested || sb.group_by || "workspace";
        const groups = [["workspace", "Workspace"], ["item", "Item"], ["item_kind", "Item type"], ["operation", "Operation"], ["domain", "Domain"], ["tag", "Tag"]];
        box.innerHTML = '<div class="sl-a-toolbar"><div class="sl-a-seg">' + groups.map((g) => '<button type="button" data-g="' + g[0] + '" class="' +
            (showbackGroup === g[0] ? "sl-a-active" : "") + '">' + g[1] + "</button>").join("") +
            "</div></div><div class=\"cap-sb\"></div>" +
            '<div class="sl-a-note"><b>Consumed cost</b> prices the CU-hours each group used. <b>Allocated cost</b> splits the whole capacity cost ' +
            "for the period (including idle time) by share of consumption. Domains and tags require Fabric administrator permissions.</div>";
        box.querySelectorAll("[data-g]").forEach((b) => b.addEventListener("click", () => {
            if (b.dataset.g === showbackGroup) return;
            showbackRequested = b.dataset.g;
            dispatch({ action: "showback", group_by: showbackRequested });
            renderShowback(box, r, cur);
        }));
        const cols = [{ key: "Group Name", label: "Group" }, { key: "CU Hours", type: "num", digits: 1 }, { key: "% of Consumption", type: "pct" },
            { key: "Consumed Cost", type: "money" }, { key: "Allocated Cost", type: "money" }];
        if (sb.group_by !== showbackGroup) { box.querySelector(".cap-sb").innerHTML = '<div class="sl-a-empty">Calculating\u2026</div>'; return; }
        sllsDataTable(box.querySelector(".cap-sb"), { rows: sb.rows || [], sortKey: "CU Hours", currency: cur,
            emptyText: r.has_consumption ? "No consumption data." : "Showback requires the Capacity Metrics app.", columns: cols,
            toolbarHtml: '<button type="button" class="sl-a-btn" data-r="csv">' + IC.download + "CSV</button>" });
        box.querySelector('[data-r="csv"]').addEventListener("click", () => sllsDownloadCsv("capacity_showback_" + showbackGroup +
            ".csv", ["Group Id", "Group Name", "CU (s)", "CU Hours", "% of Consumption", "Consumed Cost", "Allocated Cost", "Currency"], sb.rows || []));
    }

    let hist = { lakehouse: "", workspace: "", prefix: "capacity" };
    function renderHistory(box) {
        box.innerHTML = '<div class="sl-a-note">The Capacity Metrics app keeps 14 days. Append this analysis to delta tables ' +
            "(<code>&lt;prefix&gt;_utilization</code> and <code>&lt;prefix&gt;_consumption</code>) to keep a history; rows already saved are skipped. " +
            "Schedule <code>sempy_labs.capacity.save_capacity_metrics_history()</code> in a notebook to do this daily.</div>" +
            '<div class="sl-a-grid2"><label class="sl-a-field">Lakehouse<input data-h="lakehouse" value="' + sllsEsc(hist.lakehouse) + '" placeholder="Defaults to the attached lakehouse"></label>' +
            '<label class="sl-a-field">Lakehouse workspace<input data-h="workspace" value="' + sllsEsc(hist.workspace) + '" placeholder="Defaults to this workspace"></label>' +
            '<label class="sl-a-field">Table prefix<input data-h="prefix" value="' + sllsEsc(hist.prefix) + '"></label></div>' +
            '<div class="cap-actions"><button type="button" class="sl-a-btn sl-a-primary" data-r="save"' + (model.get("busy") ? " disabled" : "") + ">" + IC.save + "Save to lakehouse</button></div>";
        box.querySelectorAll("[data-h]").forEach((i) => i.addEventListener("input", () => { hist[i.dataset.h] = i.value; }));
        box.querySelector('[data-r="save"]').addEventListener("click", (e) => { e.currentTarget.disabled = true; dispatch(Object.assign({ action: "save_history" }, hist)); });
    }

    function route() {
        const sc = model.get("screen");
        if (sc === "running") renderRunning();
        else if (sc === "results" && (model.get("results") || {}).capacity) renderResults();
        else renderSetup();
    }
    model.on("change:screen", route);
    model.on("change:results", () => { if (model.get("screen") === "results") renderResults(); });
    model.on("change:showback", () => { if (model.get("screen") === "results" && tab === "showback") renderResults(); });
    model.on("change:status", () => { if (model.get("screen") !== "running") route(); });
    model.on("change:capacities", () => { if (model.get("screen") === "setup") renderSetup(); });
    model.on("change:busy", () => { if (model.get("screen") === "setup" || tab === "history") route(); });
    route();
    dispatch({ action: "list_capacities" });
}
export default { render };
"""

from sempy_labs._ui_components import (  # noqa: E402
    ANALYTICS_JS as _UI_ANALYTICS_JS,
    DARK_THEME_VARS as _UI_DARK_VARS,
    ICONS as _UI_ICONS,
    LIGHT_THEME_VARS as _UI_LIGHT_VARS,
    SEARCH_SELECT_CSS as _UI_SEARCH_SELECT_CSS,
    SEARCH_SELECT_JS as _UI_SEARCH_SELECT_JS,
    render_attribution_html as _ui_render_attribution_html,
    scoped_analytics_css as _ui_scoped_analytics_css,
    scoped_attribution_css as _ui_scoped_attribution_css,
    scoped_button_press_css as _ui_scoped_button_press_css,
    scoped_header_css as _ui_scoped_header_css,
)

_WIDGET_CSS = (
    _WIDGET_CSS.replace("__LIGHT__", _UI_LIGHT_VARS)
    .replace("__DARK__", _UI_DARK_VARS)
    .replace("__SEARCH_SELECT_CSS__", _UI_SEARCH_SELECT_CSS)
)
_WIDGET_CSS += _ui_scoped_header_css(".slls-cap")
_WIDGET_CSS += _ui_scoped_analytics_css(".slls-cap")
_WIDGET_CSS += _ui_scoped_button_press_css(".slls-cap")
_WIDGET_CSS += _ui_scoped_attribution_css(".slls-cap")

_WIDGET_JS = (
    _WIDGET_JS.replace("__SEARCH_SELECT_JS__", _UI_SEARCH_SELECT_JS)
    .replace("__ANALYTICS_JS__", _UI_ANALYTICS_JS)
    .replace("__SLLS_ATTRIBUTION__", _ui_render_attribution_html().replace("`", "\\`"))
    .replace("__IC_TITLE__", _UI_ICONS["activity"])
    .replace("__IC_SWAP__", _UI_ICONS["swap"])
    .replace("__IC_REFRESH__", _UI_ICONS["refresh"])
    .replace("__IC_SUN__", _UI_ICONS["sun"])
    .replace("__IC_MOON__", _UI_ICONS["moon"])
    .replace("__IC_FS__", _UI_ICONS["fullscreen"])
    .replace("__IC_FSX__", _UI_ICONS["fullscreen_exit"])
    .replace("__IC_PLAY__", _UI_ICONS["play"])
    .replace("__IC_DOWNLOAD__", _UI_ICONS["download"])
    .replace("__IC_SAVE__", _UI_ICONS["save"])
)
