"""Access Auditor: an interactive "who can see what" view of workspaces, items and semantic model roles,
with security findings and a recommended fix for each."""

from datetime import datetime, timezone
from typing import List, Optional
from uuid import UUID

import pandas as pd
from sempy._utils._log import log

from sempy_labs.security import _access as _a

_MAX_ACCESS_ROWS = 20000
_ROLE_ORDER = {"Admin": 4, "Member": 3, "Contributor": 2, "Viewer": 1}


def _records(df: Optional[pd.DataFrame], limit: Optional[int] = None) -> list:
    if df is None or df.empty:
        return []
    out = df.head(limit) if limit else df
    return out.astype(object).where(pd.notna(out), None).to_dict(orient="records")


def _principal_summary(access: pd.DataFrame) -> pd.DataFrame:
    """One row per principal with the breadth and highest level of their access."""

    columns = [
        "Principal Id",
        "Principal",
        "Principal Type",
        "Is Guest",
        "Workspaces",
        "Items",
        "Highest Workspace Role",
        "Via Groups",
        "Model Roles",
    ]
    if access.empty:
        return pd.DataFrame(columns=columns)

    rows = []
    for pid, g in access.groupby("Principal Id"):
        if not pid:
            continue
        first = g.iloc[0]
        roles = g[g["Access Source"] == "Workspace role"]["Permission"]
        top = max(roles, key=lambda r: _ROLE_ORDER.get(r, 0)) if len(roles) else ""
        rows.append(
            {
                "Principal Id": pid,
                "Principal": first["User Principal Name"] or first["Principal Name"],
                "Principal Type": first["Principal Type"],
                "Is Guest": bool(g["Is Guest"].any()),
                "Workspaces": g["Workspace Id"].nunique(),
                "Items": g.loc[g["Item Id"] != "", "Item Id"].nunique(),
                "Highest Workspace Role": top,
                "Via Groups": ", ".join(sorted({v for v in g["Via Group"] if v})),
                "Model Roles": (g["Access Source"] == "Model role").sum(),
            }
        )
    return pd.DataFrame(rows, columns=columns)


def _item_summary(access: pd.DataFrame) -> pd.DataFrame:
    """One row per workspace / item with how many principals reach it."""

    columns = [
        "Workspace Id",
        "Workspace Name",
        "Item Id",
        "Item Name",
        "Item Type",
        "Principals",
        "Editors",
        "Direct Grants",
        "Model Role Members",
    ]
    if access.empty:
        return pd.DataFrame(columns=columns)

    rows = []
    ws_roles = access[access["Access Source"] == "Workspace role"]
    for (ws_id, item_id), g in access.groupby(["Workspace Id", "Item Id"]):
        first = g.iloc[0]
        ws_people = ws_roles[ws_roles["Workspace Id"] == ws_id]
        principals = set(g["Principal Id"]) | (
            set(ws_people["Principal Id"]) if item_id else set()
        )
        editors = ws_people[ws_people["Permission"].isin(_a._EDIT_ROLES)][
            "Principal Id"
        ].nunique()
        rows.append(
            {
                "Workspace Id": ws_id,
                "Workspace Name": first["Workspace Name"],
                "Item Id": item_id,
                "Item Name": first["Item Name"] or "(workspace)",
                "Item Type": first["Item Type"],
                "Principals": len({p for p in principals if p}),
                "Editors": editors,
                "Direct Grants": int(
                    (
                        (g["Access Source"] == "Item permission")
                        & (g["Via Group Id"] == "")
                    ).sum()
                ),
                "Model Role Members": int((g["Access Source"] == "Model role").sum()),
            }
        )
    return pd.DataFrame(rows, columns=columns)


@log
def access_auditor(
    workspaces: Optional[str | UUID | List[str | UUID]] = None,
    dark_mode: bool = False,
):
    """
    Opens the interactive Access Auditor.

    Shows who can access what across workspace roles, item permissions and semantic model roles (RLS / OLS),
    with security groups expanded to their nested members, and lists security findings with a recommended fix
    for each (RLS bypassed by editors, roles without members, readers outside every role, missing or excessive
    admins, guests with edit access, reshare permissions, items published to web, and more).

    Two scopes are available: 'Workspace' audits the selected workspaces with the APIs available to workspace
    Admins / Members; 'Tenant' uses the Fabric admin (Scanner) APIs and is enabled for Fabric administrators.

    Parameters
    ----------
    workspaces : str | uuid.UUID | typing.List[str | uuid.UUID], default=None
        The workspace name(s) or ID(s) to preselect.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    dark_mode : bool, default=False
        If True, renders with a dark color theme.
    """

    try:
        import anywidget
        import traitlets
    except ImportError as e:
        raise ImportError(
            "The 'access_auditor' function requires the 'anywidget' package. "
            "Install it with: pip install anywidget"
        ) from e

    from IPython.display import display
    from sempy_labs._helper_functions import resolve_workspace_name_and_id
    from sempy_labs._ui_components import StepRunner, list_picker_workspaces

    if workspaces is not None and not isinstance(workspaces, (list, tuple, set)):
        workspaces = [workspaces]
    selected = []
    for w in workspaces or [None]:
        try:
            name, wid = resolve_workspace_name_and_id(w)
            selected.append({"id": str(wid).lower(), "name": name})
        except Exception:
            continue
    default_ws = selected[0] if selected else {"id": "", "name": ""}

    class AccessAuditorWidget(anywidget.AnyWidget):
        _esm = _WIDGET_JS
        _css = _WIDGET_CSS

        dark_mode = traitlets.Bool(False).tag(sync=True)
        is_admin = traitlets.Unicode("unknown").tag(sync=True)
        workspaces = traitlets.List().tag(sync=True)
        selected = traitlets.List().tag(sync=True)
        screen = traitlets.Unicode("setup").tag(sync=True)
        progress = traitlets.Dict().tag(sync=True)
        results = traitlets.Dict().tag(sync=True)
        status = traitlets.Dict().tag(sync=True)
        busy = traitlets.Bool(False).tag(sync=True)
        pending_action = traitlets.Dict().tag(sync=True)
        run = traitlets.Int(0).tag(sync=True)
        action_done = traitlets.Int(0).tag(sync=True)

    widget = AccessAuditorWidget(dark_mode=bool(dark_mode), selected=selected)
    runner = StepRunner(widget)
    state: dict = {}

    def _steps(cfg: dict) -> list:
        scope = "tenant" if cfg.get("scope") == "tenant" else "workspace"
        if scope == "tenant" and not _a._is_fabric_admin():
            raise PermissionError(
                "The tenant scope requires Fabric administrator permissions."
            )
        chosen = [w for w in (cfg.get("workspaces") or []) if w.get("id")]
        if scope == "workspace" and not chosen:
            raise ValueError("Select at least one workspace.")
        include_security = bool(cfg.get("model_security", True))
        expand = bool(cfg.get("expand_groups", True))

        state.clear()
        state.update(
            scope=scope,
            rows=[],
            models={},
            names={w["id"]: w.get("name", "") for w in chosen},
            security={},
            errors=[],
            groups={},
            widely=[],
            ids=[w["id"] for w in chosen],
        )
        steps = []

        def plan_after_collection():
            # Model and group steps depend on what was collected, so they are
            # appended once the collection steps have run.
            more = []
            if include_security:
                for wid, ms in state["models"].items():
                    for m in ms:

                        def read_roles(wid=wid, m=m):
                            mid = _a._norm(m.get("id"))
                            sec = _a._model_security(mid, wid)
                            state["security"][mid] = sec
                            if sec:
                                state["rows"].extend(
                                    _a._model_roles_rows(
                                        wid, state["names"].get(wid, ""), m, sec
                                    )
                                )

                        more.append(
                            (
                                f"Reading roles of '{m.get('displayName', '')}'",
                                read_roles,
                            )
                        )
            if expand:
                # Model role members only become known after the role steps run,
                # so the groups to expand are listed by a step queued after them.
                more.append(("Listing security groups", _queue_groups))
            if scope == "tenant":
                more.append(
                    (
                        "Checking items shared widely",
                        lambda: state.update(widely=_a._widely_shared()),
                    )
                )
            runner.steps.extend(more)

        def _queue_groups():
            group_ids = sorted(
                {
                    r["Principal Id"]
                    for r in state["rows"]
                    if r["Principal Type"] == "Group"
                }
            )
            insert_at = runner.index + 1
            for gid in group_ids:
                name = next(
                    (
                        r["Principal Name"]
                        for r in state["rows"]
                        if r["Principal Id"] == gid
                    ),
                    gid,
                )
                runner.steps.insert(
                    insert_at,
                    (
                        f"Expanding group '{name}'",
                        lambda gid=gid: _a._group_members(gid, state["groups"]),
                    ),
                )

        if scope == "workspace":
            for w in chosen:

                def read_ws(w=w):
                    try:
                        rows, items = _a._workspace_scope_rows(
                            w["id"], w.get("name", "")
                        )
                    except Exception as e:
                        state["errors"].append(
                            {
                                "Workspace Id": w["id"],
                                "Workspace Name": w.get("name", ""),
                                "Error": str(e),
                            }
                        )
                        return
                    state["rows"].extend(rows)
                    state["models"][w["id"]] = [
                        i for i in items if i.get("type") == "SemanticModel"
                    ]

                steps.append(
                    (f"Reading access for '{w.get('name', w['id'])}'", read_ws)
                )
        else:

            def list_all():
                if state["ids"]:
                    return
                ids = []
                for page in _a._base_api(
                    request="/v1/admin/workspaces?type=Workspace&state=Active",
                    uses_pagination=True,
                    client="fabric_sp",
                ):
                    for w in page.get("workspaces", page.get("value", [])):
                        ids.append(_a._norm(w.get("id")))
                state["ids"] = ids
                insert_at = runner.index + 1
                for i in range(0, len(ids), 100):
                    end = i + 100
                    batch = ids[i:end]
                    runner.steps.insert(
                        insert_at,
                        (
                            f"Scanning workspaces {i + 1:,}-{i + len(batch):,} of {len(ids):,}",
                            lambda b=batch: scan(b),
                        ),
                    )
                    insert_at += 1

            def scan(batch):
                from sempy_labs.admin._scanner import scan_workspaces

                r, m, n = _a._scan_rows(
                    scan_workspaces(artifact_users=True, workspace=batch)
                )
                state["rows"].extend(r)
                state["models"].update(m)
                state["names"].update(n)

            steps.append(("Listing workspaces", list_all))
            if chosen:
                for i in range(0, len(chosen), 100):
                    end = i + 100
                    batch = [w["id"] for w in chosen[i:end]]
                    steps.append(
                        (f"Scanning {len(batch)} workspaces", lambda b=batch: scan(b))
                    )

        steps.append(("Planning the audit", plan_after_collection))
        return steps

    def _finish():
        rows = state["rows"]
        failed = []
        if any(r["Principal Type"] == "Group" for r in rows):
            rows, failed = (
                _a._expand_groups(rows, state["groups"])
                if state["groups"]
                else (rows, [])
            )
        access = (
            pd.DataFrame(rows, columns=list(_a.ACCESS_COLUMNS))
            if rows
            else _a._create_dataframe(columns=_a.ACCESS_COLUMNS)
        )
        data = {
            "scope": state["scope"],
            "access": access,
            "models": state["models"],
            "security": state["security"],
            "workspace_names": state["names"],
            "failed_groups": failed,
            "errors": state["errors"],
            "widely_shared": state["widely"],
        }
        risks = _a._build_risks(data)
        state["access"], state["risks"] = access, risks
        principals = _principal_summary(access)
        items = _item_summary(access)
        counts = risks["Severity"].value_counts().to_dict() if not risks.empty else {}
        widget.results = {
            "scope": state["scope"],
            "audited_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
            "summary": {
                "workspaces": len(state["names"]),
                "items": (
                    int(items[items["Item Id"] != ""].shape[0])
                    if not items.empty
                    else 0
                ),
                "principals": int(principals.shape[0]),
                "guests": (
                    int(principals["Is Guest"].sum()) if not principals.empty else 0
                ),
                "high": int(counts.get("High", 0)),
                "medium": int(counts.get("Medium", 0)),
                "low": int(counts.get("Low", 0)),
                "info": int(counts.get("Info", 0)),
            },
            "risks": _records(risks),
            "principals": _records(principals),
            "items": _records(items),
            "access": _records(access, _MAX_ACCESS_ROWS),
            "truncated": len(access) > _MAX_ACCESS_ROWS,
        }
        widget.screen = "results"

    def _handle(action: dict):
        act = action.get("action")
        if act == "init":
            widget.workspaces = list_picker_workspaces(
                default_ws["id"], default_ws["name"]
            )
            widget.is_admin = "yes" if _a._is_fabric_admin() else "no"
        elif act == "list_workspaces":
            widget.workspaces = list_picker_workspaces(
                default_ws["id"], default_ws["name"]
            )
        elif act == "audit":
            widget.status = {}
            widget.screen = "running"
            runner.start(_steps(action.get("config") or {}), on_done=_finish)
        elif act == "step":
            runner.step(action.get("job"))
            if (widget.progress or {}).get("error"):
                widget.status = {"kind": "error", "message": widget.progress["error"]}
                widget.screen = "setup"
        elif act == "cancel":
            runner.cancel(action.get("job"))
            widget.screen = "setup"
        elif act == "save":
            from sempy_labs._helper_functions import save_as_delta_table
            import re

            stamp = pd.Timestamp(datetime.now(timezone.utc)).tz_localize(None)
            written = []
            for name, df in (
                ("effective_access", state.get("access")),
                ("access_risks", state.get("risks")),
            ):
                if df is None or df.empty:
                    continue
                df = df.copy()
                df.insert(0, "Audit Time", stamp)
                df["Scope"] = state.get("scope", "")
                df.columns = [
                    re.sub(r"[^0-9a-zA-Z]+", "_", c).strip("_") for c in df.columns
                ]
                prefix = str(action.get("prefix") or "").strip("_")
                table = f"{prefix}_{name}" if prefix else name
                save_as_delta_table(
                    dataframe=df,
                    delta_table_name=table,
                    write_mode="append",
                    merge_schema=True,
                    lakehouse=action.get("lakehouse") or None,
                    workspace=action.get("workspace") or None,
                )
                written.append(f"{table} ({len(df):,} rows)")
            widget.status = {
                "kind": "success",
                "message": "Saved " + ", ".join(written) + ".",
            }

    def _on_run(_change):
        widget.busy = True
        try:
            _handle(dict(widget.pending_action or {}))
        except Exception as e:
            widget.status = {"kind": "error", "message": str(e)}
            if widget.screen == "running":
                widget.screen = "setup"
        finally:
            widget.busy = False
            widget.action_done = widget.action_done + 1

    widget.observe(_on_run, names=["run"])
    display(widget)


_WIDGET_CSS = """
.slls-aud {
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
@media (prefers-color-scheme: dark) { .slls-aud.slls-aud-auto { __DARK__ } }
.slls-aud.slls-aud-dark { __DARK__ }
.slls-aud * { box-sizing: border-box; }
.slls-aud.slls-aud-fs {
    position: fixed; inset: 0; z-index: 2147483000; width: 100vw; height: 100vh; max-width: none;
    margin: 0; border: none; border-radius: 0; box-shadow: none; overflow: auto;
}
.slls-aud.slls-aud-fs .sl-a-tablewrap { max-height: calc(100vh - 380px); }
.slls-aud .aud-body { margin-top: 18px; }
.slls-aud .aud-actions { display: flex; gap: 8px; justify-content: flex-end; margin-top: 18px; }
.slls-aud .aud-chips { display: flex; flex-wrap: wrap; gap: 6px; margin-top: 8px; }
.slls-aud .aud-chip {
    display: inline-flex; align-items: center; gap: 6px; padding: 4px 6px 4px 10px; border-radius: 14px;
    background: var(--ui-accent-soft); color: var(--ui-text); font-size: 12.5px;
}
.slls-aud .aud-chip button {
    appearance: none; border: none; background: transparent; color: var(--ui-text-secondary); cursor: pointer;
    font: inherit; font-size: 14px; line-height: 1; padding: 0 4px;
}
.slls-aud .aud-pick { display: flex; gap: 8px; align-items: center; max-width: 560px; }
.slls-aud .aud-pick > div:first-child { flex: 1; }
.slls-aud .aud-risk { border: 1px solid var(--ui-border); border-radius: 12px; padding: 12px 14px; margin-bottom: 10px; }
.slls-aud .aud-risk-top { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
.slls-aud .aud-risk-title { font-weight: 600; font-size: 13.5px; flex: 1 1 260px; }
.slls-aud .aud-risk-where { font-size: 12px; color: var(--ui-text-tertiary); }
.slls-aud .aud-risk-who { margin-top: 6px; font-size: 12.5px; color: var(--ui-text-secondary); word-break: break-word; }
.slls-aud .aud-risk-fix { margin-top: 6px; font-size: 12.5px; line-height: 1.45; }
.slls-aud .aud-success { border: 1px solid var(--ui-border); background: var(--ui-accent-soft); border-radius: 8px; padding: 10px 12px; margin: 10px 0; }
__SEARCH_SELECT_CSS__
"""

_WIDGET_JS = r"""
__SEARCH_SELECT_JS__
__ANALYTICS_JS__

function render({ model, el }) {
    const root = document.createElement("div");
    root.className = "slls-aud";
    el.appendChild(root);
    const IC = { title: `__IC_TITLE__`, swap: `__IC_SWAP__`, reload: `__IC_REFRESH__`, sun: `__IC_SUN__`, moon: `__IC_MOON__`,
        fs: `__IC_FS__`, fsx: `__IC_FSX__`, play: `__IC_PLAY__`, download: `__IC_DOWNLOAD__`, save: `__IC_SAVE__`, plus: `__IC_PLUS__` };
    const ATTR = `__SLLS_ATTRIBUTION__`;

    let fsMode = false, tab = "risks", cancelled = false, picker = null, sevFilter = "All";
    let cfg = { scope: "workspace", model_security: true, expand_groups: true };
    let pickValue = "";

    function applyTheme() {
        root.classList.remove("slls-aud-dark", "slls-aud-auto");
        const dm = model.get("dark_mode");
        if (dm === true) root.classList.add("slls-aud-dark");
        else if (dm === null || dm === undefined) root.classList.add("slls-aud-auto");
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

    function header(subtitle, extra) {
        const d = model.get("dark_mode") === true;
        return '<div class="sl-header"><span class="sl-title-icon">' + IC.title + '</span><div class="sl-titlewrap">' +
            '<div class="sl-title-row"><div class="sl-title">Access Auditor</div>' + (extra || "") + "</div>" +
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
        root.classList.toggle("slls-aud-fs", on);
        try {
            if (on) { const rq = root.requestFullscreen || root.webkitRequestFullscreen; if (rq) { const p = rq.call(root); if (p && p.catch) p.catch(() => {}); } }
            else if (document.fullscreenElement) { const p = document.exitFullscreen(); if (p && p.catch) p.catch(() => {}); }
        } catch (e) { /* the CSS overlay handles it */ }
        route();
    }
    document.addEventListener("fullscreenchange", () => { if (!document.fullscreenElement && fsMode) { fsMode = false; root.classList.remove("slls-aud-fs"); route(); } });

    function statusHtml() {
        const s = model.get("status") || {};
        if (!s.message) return "";
        return '<div class="' + (s.kind === "error" ? "sl-a-alert" : "aud-success") + '">' + sllsEsc(s.message) + "</div>";
    }

    // ---------------- Setup ----------------
    function renderSetup() {
        const admin = model.get("is_admin");
        const sel = model.get("selected") || [];
        const tenantNote = admin === "no" ? "Tenant scope requires Fabric administrator permissions." : admin === "unknown" ? "Checking administrator permissions\u2026" : "";
        if (cfg.scope === "tenant" && admin !== "yes") cfg.scope = "workspace";
        root.innerHTML = header(cfg.scope === "tenant" ? "Tenant-wide audit" : "Workspace audit") + '<div class="aud-body">' + statusHtml() +
            '<div class="sl-a-section">Scope</div><div class="sl-a-seg"><button type="button" data-s="workspace" class="' + (cfg.scope === "workspace" ? "sl-a-active" : "") + '">Workspaces</button>' +
            '<button type="button" data-s="tenant" class="' + (cfg.scope === "tenant" ? "sl-a-active" : "") + '"' + (admin === "yes" ? "" : " disabled") + ' title="' +
                sllsEsc(tenantNote) + '">Tenant (Fabric admin)</button></div>' +
            (tenantNote ? '<div class="sl-a-muted" style="margin-top:6px">' + sllsEsc(tenantNote) + "</div>" : "") +
            '<div class="sl-a-section">' + (cfg.scope === "tenant" ? "Workspaces (leave empty to audit every active workspace)" : "Workspaces") + "</div>" +
            '<div class="aud-pick"><div class="aud-picker"></div><button type="button" class="sl-a-btn" data-r="add">' + IC.plus + 'Add</button>' +
            '<button type="button" class="sl-reload-btn" data-r="reload" title="Reload workspaces">' + IC.reload + "</button></div>" +
            '<div class="aud-chips">' + sel.map((w, i) => '<span class="aud-chip">' + sllsEsc(w.name || w.id) + '<button type="button" data-x="' + i +
                '" title="Remove">\u00d7</button></span>').join("") + "</div>" +
            '<div class="sl-a-section">Options</div>' +
            '<label class="sl-a-check"><input type="checkbox" data-o="model_security"' + (cfg.model_security ? " checked" : "") +
                "> Read semantic model roles (RLS / OLS) \u2014 needs write permission on each model</label>" +
            '<label class="sl-a-check" style="margin-top:6px"><input type="checkbox" data-o="expand_groups"' + (cfg.expand_groups ? " checked" : "") +
                "> Expand security groups to their nested members (Microsoft Graph, service principal authentication)</label>" +
            '<div class="aud-actions">' + ((model.get("results") || {}).summary ? '<button type="button" class="sl-a-btn" data-r="back">Back to results</button>' : "") +
            '<button type="button" class="sl-a-btn sl-a-primary" data-r="audit"' + (cfg.scope === "workspace" && !sel.length ? " disabled" : "") + ">" + IC.play +
                "Run audit</button></div></div>" + ATTR;
        wireHeader();
        if (!picker) {
            picker = createSearchSelect({ placeholder: "Select a workspace\u2026", searchPlaceholder: "Filter workspaces\u2026", ariaLabel: "Workspace",
                emptyLabel: "Loading workspaces\u2026", onChange: (o) => { pickValue = o ? o.value : ""; } });
        }
        root.querySelector(".aud-picker").appendChild(picker.el);
        picker.setOptions((model.get("workspaces") || []).map((w) => ({ value: w.id, label: w.name })), pickValue);
        root.querySelectorAll("[data-s]").forEach((b) => b.addEventListener("click", () => { if (!b.disabled) { cfg.scope = b.dataset.s; renderSetup(); } }));
        root.querySelectorAll("[data-o]").forEach((c) => c.addEventListener("change", () => { cfg[c.dataset.o] = c.checked; }));
        root.querySelector('[data-r="add"]').addEventListener("click", () => {
            if (!pickValue) return;
            const w = (model.get("workspaces") || []).find((x) => x.id === pickValue);
            const cur = (model.get("selected") || []).slice();
            if (w && !cur.some((x) => x.id === w.id)) { cur.push({ id: w.id, name: w.name }); model.set("selected", cur); model.save_changes(); }
            renderSetup();
        });
        root.querySelectorAll("[data-x]").forEach((b) => b.addEventListener("click", () => {
            const cur = (model.get("selected") || []).slice();
            cur.splice(Number(b.dataset.x), 1);
            model.set("selected", cur); model.save_changes(); renderSetup();
        }));
        root.querySelector('[data-r="reload"]').addEventListener("click", (e) => { e.currentTarget.classList.add("sl-spinning"); dispatch({ action: "list_workspaces" }); });
        const back = root.querySelector('[data-r="back"]');
        if (back) back.addEventListener("click", () => { model.set("screen", "results"); model.save_changes(); route(); });
        root.querySelector('[data-r="audit"]').addEventListener("click", () => {
            cancelled = false;
            model.set("status", {});
            dispatch({ action: "audit", config: Object.assign({}, cfg, { workspaces: model.get("selected") || [] }) });
        });
    }

    // ---------------- Running ----------------
    function renderRunning() {
        root.innerHTML = header(cfg.scope === "tenant" ? "Tenant-wide audit" : "Workspace audit") + '<div class="aud-body"><div class="aud-prog"></div></div>' + ATTR;
        wireHeader();
        const p = model.get("progress") || {};
        sllsProgress(root.querySelector(".aud-prog"), p, () => { cancelled = true; dispatch({ action: "cancel", job: p.job }); });
    }
    model.on("change:progress", () => {
        const p = model.get("progress") || {};
        if (!p.done && !cancelled) dispatch({ action: "step", job: p.job });
        if (model.get("screen") === "running") renderRunning();
    });

    // ---------------- Results ----------------
    const accessCols = [{ key: "Workspace Name", label: "Workspace" }, { key: "Item Name", label: "Item" }, { key: "Item Type", label: "Type" },
        { key: "Access Source", label: "Source" }, { key: "Permission" }, { key: "Principal Name", label: "Principal" },
        { key: "User Principal Name", label: "UPN" }, { key: "Principal Type", label: "Kind" }, { key: "Via Group" }, { key: "Is Guest", label: "Guest" }];

    function renderResults() {
        const r = model.get("results") || {}, s = r.summary || {};
        root.innerHTML = header((r.scope === "tenant" ? "Tenant-wide audit" : "Workspace audit") + " \u00b7 " + sllsEsc(r.audited_at),
            '<button type="button" class="sl-change-btn" data-r="swap" title="Change scope / workspaces">' + IC.swap + "</button>") +
            '<div class="aud-body">' + statusHtml() + (r.truncated ? '<div class="sl-a-note">Only the first 20,000 access rows are shown; export to a lakehouse for the full list.</div>' : "") +
            '<div class="aud-cards"></div><div class="aud-tabs"></div><div class="aud-tab"></div></div>' + ATTR;
        wireHeader();
        sllsCards(root.querySelector(".aud-cards"), [
            { label: "High risks", value: sllsFmtNum(s.high), tone: s.high ? "bad" : "ok" },
            { label: "Medium risks", value: sllsFmtNum(s.medium), tone: s.medium ? "warn" : "" },
            { label: "Principals", value: sllsFmtNum(s.principals), sub: sllsFmtNum(s.guests) + " guest" + (s.guests === 1 ? "" : "s") },
            { label: "Workspaces", value: sllsFmtNum(s.workspaces) },
            { label: "Items with grants", value: sllsFmtNum(s.items) },
        ]);
        sllsTabs(root.querySelector(".aud-tabs"), [
            { key: "risks", label: "Findings", count: (r.risks || []).length },
            { key: "principals", label: "By principal", count: (r.principals || []).length },
            { key: "items", label: "By item", count: (r.items || []).length },
            { key: "access", label: "All access", count: (r.access || []).length },
            { key: "export", label: "Export" },
        ], tab, (k) => { tab = k; renderResults(); });
        const box = root.querySelector(".aud-tab");
        if (tab === "risks") renderRisks(box, r);
        else if (tab === "principals") renderPrincipals(box, r);
        else if (tab === "items") renderItems(box, r);
        else if (tab === "access") renderAccess(box, r);
        else renderExport(box, r);
    }

    function renderRisks(box, r) {
        const sevs = ["All", "High", "Medium", "Low", "Info"];
        const rows = (r.risks || []).filter((x) => sevFilter === "All" || x.Severity === sevFilter);
        box.innerHTML = '<div class="sl-a-toolbar"><div class="sl-a-seg">' + sevs.map((v) => '<button type="button" data-v="' + v + '" class="' +
            (sevFilter === v ? "sl-a-active" : "") + '">' + v + "</button>").join("") + "</div></div>" +
            (rows.length ? rows.map((x) => '<div class="aud-risk"><div class="aud-risk-top">' + sllsPill(x.Severity) + '<div class="aud-risk-title">' + sllsEsc(x.Finding) + "</div>" +
                '<span class="aud-risk-where">' + sllsEsc(x.Category) + (x["Workspace Name"] ? " \u00b7 " + sllsEsc(x["Workspace Name"]) : "") + (x["Item Name"] ? " \u00b7 " +
                    sllsEsc(x["Item Name"]) : "") + "</span></div>" +
                (x.Principals ? '<div class="aud-risk-who">' + sllsEsc(x.Principals) + "</div>" : "") +
                '<div class="aud-risk-fix"><b>Fix:</b> ' + sllsEsc(x.Recommendation) + "</div></div>").join("")
                : '<div class="sl-a-empty">No findings' + (sevFilter === "All" ? "" : " of this severity") + ".</div>");
        box.querySelectorAll("[data-v]").forEach((b) => b.addEventListener("click", () => { sevFilter = b.dataset.v; renderRisks(box, r); }));
    }

    function detailTable(container, rows, title) {
        container.innerHTML = '<div class="sl-a-section">' + sllsEsc(title) + '</div><div class="aud-detail-t"></div>';
        sllsDataTable(container.querySelector(".aud-detail-t"), { rows, columns: accessCols, emptyText: "No access rows." });
    }

    function renderPrincipals(box, r) {
        box.innerHTML = '<div class="aud-p"></div><div class="aud-detail"></div>';
        sllsDataTable(box.querySelector(".aud-p"), { rows: r.principals || [], sortKey: "Workspaces", searchPlaceholder: "Find a user, group or service principal\u2026",
            columns: [{ key: "Principal" }, { key: "Principal Type", label: "Kind" }, { key: "Is Guest", label: "Guest" }, { key: "Highest Workspace Role", label: "Highest role",
                order: ["", "Viewer", "Contributor", "Member", "Admin"] }, { key: "Workspaces", type: "num" }, { key: "Items", type: "num" },
                { key: "Model Roles", type: "num" }, { key: "Via Groups", type: "wrap" }],
            onRowClick: (p) => detailTable(box.querySelector(".aud-detail"), (r.access || []).filter((a) => a["Principal Id"] === p["Principal Id"] || a["Via Group Id"] === p["Principal Id"]),
                "Access of " + p.Principal) });
    }

    function renderItems(box, r) {
        box.innerHTML = '<div class="aud-i"></div><div class="aud-detail"></div>';
        sllsDataTable(box.querySelector(".aud-i"), { rows: r.items || [], sortKey: "Principals", searchPlaceholder: "Filter workspaces and items\u2026",
            columns: [{ key: "Workspace Name", label: "Workspace" }, { key: "Item Name", label: "Item" }, { key: "Item Type", label: "Type" },
                { key: "Principals", type: "num" }, { key: "Editors", type: "num" }, { key: "Direct Grants", type: "num" }, { key: "Model Role Members", type: "num" }],
            onRowClick: (it) => detailTable(box.querySelector(".aud-detail"), (r.access || []).filter((a) => a["Workspace Id"] === it["Workspace Id"] &&
                (a["Item Id"] === it["Item Id"] || (it["Item Id"] && a["Access Source"] === "Workspace role"))), "Who can access " + it["Item Name"]) });
    }

    function renderAccess(box, r) {
        sllsDataTable(box, { rows: r.access || [], columns: accessCols, searchPlaceholder: "Filter access\u2026",
            toolbarHtml: '<button type="button" class="sl-a-btn" data-r="csv">' + IC.download + "CSV</button>" });
        box.querySelector('[data-r="csv"]').addEventListener("click", () => sllsDownloadCsv("effective_access.csv", accessCols.map((c) => c.key), r.access || []));
    }

    let exp = { lakehouse: "", workspace: "", prefix: "" };
    function renderExport(box, r) {
        box.innerHTML = '<div class="sl-a-note">Appends the effective access and the findings to the <code>[prefix_]effective_access</code> and ' +
            "<code>[prefix_]access_risks</code> delta tables, stamped with the audit time, so audits can be compared over time.</div>" +
            '<div class="sl-a-grid2"><label class="sl-a-field">Lakehouse<input data-e="lakehouse" value="' + sllsEsc(exp.lakehouse) + '" placeholder="Defaults to the attached lakehouse"></label>' +
            '<label class="sl-a-field">Lakehouse workspace<input data-e="workspace" value="' + sllsEsc(exp.workspace) + '" placeholder="Defaults to this workspace"></label>' +
            '<label class="sl-a-field">Table prefix<input data-e="prefix" value="' + sllsEsc(exp.prefix) + '"></label></div>' +
            '<div class="aud-actions"><button type="button" class="sl-a-btn" data-r="csvr">' + IC.download + 'Findings CSV</button>' +
            '<button type="button" class="sl-a-btn sl-a-primary" data-r="save"' + (model.get("busy") ? " disabled" : "") + ">" + IC.save + "Save to lakehouse</button></div>";
        box.querySelectorAll("[data-e]").forEach((i) => i.addEventListener("input", () => { exp[i.dataset.e] = i.value; }));
        box.querySelector('[data-r="csvr"]').addEventListener("click", () => sllsDownloadCsv("access_risks.csv",
            ["Severity", "Category", "Finding", "Workspace Name", "Item Name", "Principals", "Count", "Recommendation"], r.risks || []));
        box.querySelector('[data-r="save"]').addEventListener("click", (e) => { e.currentTarget.disabled = true; dispatch(Object.assign({ action: "save" }, exp)); });
    }

    function route() {
        const sc = model.get("screen");
        if (sc === "running") renderRunning();
        else if (sc === "results" && (model.get("results") || {}).summary) renderResults();
        else renderSetup();
    }
    model.on("change:screen", route);
    model.on("change:results", () => { if (model.get("screen") === "results") renderResults(); });
    model.on("change:status", () => { if (model.get("screen") !== "running") route(); });
    model.on("change:workspaces", () => { if (model.get("screen") === "setup") renderSetup(); });
    model.on("change:is_admin", () => { if (model.get("screen") === "setup") renderSetup(); });
    route();
    dispatch({ action: "init" });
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
_WIDGET_CSS += _ui_scoped_header_css(".slls-aud")
_WIDGET_CSS += _ui_scoped_analytics_css(".slls-aud")
_WIDGET_CSS += _ui_scoped_button_press_css(".slls-aud")
_WIDGET_CSS += _ui_scoped_attribution_css(".slls-aud")

_WIDGET_JS = (
    _WIDGET_JS.replace("__SEARCH_SELECT_JS__", _UI_SEARCH_SELECT_JS)
    .replace("__ANALYTICS_JS__", _UI_ANALYTICS_JS)
    .replace("__SLLS_ATTRIBUTION__", _ui_render_attribution_html().replace("`", "\\`"))
    .replace("__IC_TITLE__", _UI_ICONS["shield_check"])
    .replace("__IC_SWAP__", _UI_ICONS["swap"])
    .replace("__IC_REFRESH__", _UI_ICONS["refresh"])
    .replace("__IC_SUN__", _UI_ICONS["sun"])
    .replace("__IC_MOON__", _UI_ICONS["moon"])
    .replace("__IC_FS__", _UI_ICONS["fullscreen"])
    .replace("__IC_FSX__", _UI_ICONS["fullscreen_exit"])
    .replace("__IC_PLAY__", _UI_ICONS["play"])
    .replace("__IC_DOWNLOAD__", _UI_ICONS["download"])
    .replace("__IC_SAVE__", _UI_ICONS["save"])
    .replace("__IC_PLUS__", _UI_ICONS["plus"])
)
