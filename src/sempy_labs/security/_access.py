from typing import Dict, List, Optional, Tuple
from uuid import UUID

import pandas as pd
from sempy._utils._log import log

import sempy_labs._icons as icons
from sempy_labs._helper_functions import (
    _base_api,
    _create_dataframe,
    _is_valid_uuid,
    resolve_workspace_name_and_id,
)

_EDIT_ROLES = ("Admin", "Member", "Contributor")
_MAX_LISTED = 10

ACCESS_COLUMNS = {
    "Workspace Id": "string",
    "Workspace Name": "string",
    "Item Id": "string",
    "Item Name": "string",
    "Item Type": "string",
    "Access Source": "string",
    "Permission": "string",
    "Principal Id": "string",
    "Principal Name": "string",
    "Principal Type": "string",
    "User Principal Name": "string",
    "Via Group Id": "string",
    "Via Group": "string",
    "Is Guest": "bool",
}

RISK_COLUMNS = {
    "Severity": "string",
    "Category": "string",
    "Finding": "string",
    "Workspace Name": "string",
    "Workspace Id": "string",
    "Item Name": "string",
    "Item Id": "string",
    "Principals": "string",
    "Count": "int",
    "Recommendation": "string",
}

# Scanner API artifact collections and the key of their access right.
_SCAN_ARTIFACTS = {
    "reports": ("Report", "reportUserAccessRight"),
    "datasets": ("SemanticModel", "datasetUserAccessRight"),
    "dashboards": ("Dashboard", "dashboardUserAccessRight"),
    "dataflows": ("Dataflow", "dataflowUserAccessRight"),
    "datamarts": ("Datamart", "datamartUserAccessRight"),
}


def _norm(value) -> str:
    return str(value or "").strip().lower()


def _count(n: int, singular: str, plural: str) -> str:
    return f"{n:,} {singular if n == 1 else plural}"


def _is_guest(upn: str) -> bool:
    return "#ext#" in _norm(upn)


def _principal_type(value: str) -> str:
    v = _norm(value)
    if v == "user":
        return "User"
    if v == "group":
        return "Group"
    if v in ("app", "serviceprincipal"):
        return "ServicePrincipal"
    if v == "serviceprincipalprofile":
        return "ServicePrincipalProfile"
    return str(value or "")


def _row(**kwargs) -> dict:
    row = {k: "" for k in ACCESS_COLUMNS}
    row.update({k: v for k, v in kwargs.items() if v is not None})
    row["Is Guest"] = bool(kwargs.get("Is Guest")) or _is_guest(
        row.get("User Principal Name")
    )
    return row


# --------------------------------------------------------------------------- #
# Collectors
# --------------------------------------------------------------------------- #
def _is_fabric_admin() -> bool:
    """Whether the caller can use the Fabric admin APIs."""

    try:
        _base_api(request="/v1/admin/tenantsettings", client="fabric_sp")
        return True
    except Exception:
        return False


def _workspace_scope_rows(
    workspace_id: str, workspace_name: str
) -> Tuple[List[dict], List[dict]]:
    """Workspace role and semantic model permission rows for a workspace (non-admin APIs)."""

    rows: List[dict] = []
    for page in _base_api(
        request=f"/v1/workspaces/{workspace_id}/roleAssignments",
        uses_pagination=True,
        client="fabric_sp",
    ):
        for ra in page.get("value", []):
            p = ra.get("principal", {}) or {}
            rows.append(
                _row(
                    **{
                        "Workspace Id": workspace_id,
                        "Workspace Name": workspace_name,
                        "Item Type": "Workspace",
                        "Access Source": "Workspace role",
                        "Permission": ra.get("role", ""),
                        "Principal Id": _norm(p.get("id")),
                        "Principal Name": p.get("displayName", ""),
                        "Principal Type": _principal_type(p.get("type")),
                        "User Principal Name": (p.get("userDetails") or {}).get(
                            "userPrincipalName", ""
                        ),
                    }
                )
            )

    items: List[dict] = []
    for page in _base_api(
        request=f"/v1/workspaces/{workspace_id}/items",
        uses_pagination=True,
        client="fabric_sp",
    ):
        items.extend(page.get("value", []))

    for it in items:
        if it.get("type") != "SemanticModel":
            continue
        try:
            response = _base_api(
                request=f"/v1.0/myorg/groups/{workspace_id}/datasets/{it.get('id')}/users",
                client="fabric_sp",
            ).json()
        except Exception:
            continue
        for u in response.get("value", []):
            rows.append(
                _user_row(
                    workspace_id,
                    workspace_name,
                    u,
                    _norm(it.get("id")),
                    it.get("displayName", ""),
                    "SemanticModel",
                    "Item permission",
                    "datasetUserAccessRight",
                )
            )

    return rows, items


def _user_row(
    ws_id, ws_name, user, item_id, item_name, item_type, source, right_key
) -> dict:
    """An access row from a Power BI 'user' object (dataset users / Scanner API)."""

    is_user = user.get("principalType") == "User"
    return _row(
        **{
            "Workspace Id": ws_id,
            "Workspace Name": ws_name,
            "Item Id": item_id,
            "Item Name": item_name,
            "Item Type": item_type,
            "Access Source": source,
            "Permission": user.get(right_key, ""),
            "Principal Id": _norm(user.get("graphId") or user.get("identifier")),
            "Principal Name": user.get("displayName") or user.get("identifier", ""),
            "Principal Type": _principal_type(user.get("principalType")),
            "User Principal Name": user.get("emailAddress")
            or (user.get("identifier") if is_user else ""),
        }
    )


def _scan_rows(
    scan: dict,
) -> Tuple[List[dict], Dict[str, List[dict]], Dict[str, str]]:
    """Access rows, semantic models per workspace and workspace names from a Scanner API result."""

    rows: List[dict] = []
    models: Dict[str, List[dict]] = {}
    names: Dict[str, str] = {}

    for ws in scan.get("workspaces", []):
        ws_id = _norm(ws.get("id"))
        ws_name = ws.get("name", "")
        names[ws_id] = ws_name
        for u in ws.get("users", []) or []:
            rows.append(
                _user_row(
                    ws_id,
                    ws_name,
                    u,
                    "",
                    "",
                    "Workspace",
                    "Workspace role",
                    "groupUserAccessRight",
                )
            )
        for key, value in ws.items():
            if key == "users" or not isinstance(value, list):
                continue
            if key in _SCAN_ARTIFACTS:
                item_type, right_key = _SCAN_ARTIFACTS[key]
            else:
                # Fabric items are returned under their item type (e.g. 'Lakehouse').
                item_type, right_key = key[:1].upper() + key[1:], ""
            for art in value:
                if not isinstance(art, dict):
                    continue
                if item_type == "SemanticModel":
                    models.setdefault(ws_id, []).append(
                        {"id": art.get("id"), "displayName": art.get("name", "")}
                    )
                for u in art.get("users", []) or []:
                    key_name = right_key or next(
                        (k for k in u if k.endswith("UserAccessRight")), ""
                    )
                    rows.append(
                        _user_row(
                            ws_id,
                            ws_name,
                            u,
                            _norm(art.get("id")),
                            art.get("name") or art.get("displayName", ""),
                            item_type,
                            "Item permission",
                            key_name,
                        )
                    )
    return rows, models, names


def _tenant_scope(
    workspace_ids: Optional[List[str]],
) -> Tuple[List[dict], Dict[str, List[dict]], Dict[str, str]]:
    from sempy_labs.admin._scanner import scan_workspaces

    if not workspace_ids:
        workspace_ids = []
        for page in _base_api(
            request="/v1/admin/workspaces?type=Workspace&state=Active",
            uses_pagination=True,
            client="fabric_sp",
        ):
            for w in page.get("workspaces", page.get("value", [])):
                workspace_ids.append(_norm(w.get("id")))

    rows, models, names = [], {}, {}
    # The Scanner API accepts at most 100 workspaces per scan.
    for i in range(0, len(workspace_ids), 100):
        end = i + 100
        scan = scan_workspaces(artifact_users=True, workspace=workspace_ids[i:end])
        r, m, n = _scan_rows(scan)
        rows.extend(r)
        models.update(m)
        names.update(n)
    return rows, models, names


def _group_members(
    group_id: str, cache: Dict[str, Optional[List[dict]]]
) -> Optional[List[dict]]:
    """Transitive (nested) members of an Entra ID group, or None when it cannot be read."""

    if group_id in cache:
        return cache[group_id]
    if not _is_valid_uuid(group_id):
        cache[group_id] = None
        return None
    members: List[dict] = []
    try:
        for page in _base_api(
            request=f"groups/{group_id}/transitiveMembers?$select=id,displayName,userPrincipalName,mail,appId",
            client="graph",
            uses_pagination=True,
        ):
            for v in page.get("value", []):
                odata = _norm(v.get("@odata.type"))
                if odata.endswith("group"):
                    continue
                members.append(
                    {
                        "id": _norm(v.get("id")),
                        "name": v.get("displayName", ""),
                        "upn": v.get("userPrincipalName") or v.get("mail") or "",
                        "type": (
                            "ServicePrincipal"
                            if odata.endswith("serviceprincipal")
                            else "User"
                        ),
                    }
                )
    except Exception:
        cache[group_id] = None
        return None
    cache[group_id] = members
    return members


def _expand_groups(
    rows: List[dict], cache: Dict[str, Optional[List[dict]]]
) -> Tuple[List[dict], List[dict]]:
    """Adds one row per (nested) group member; returns (rows, groups which could not be expanded)."""

    expanded: List[dict] = []
    failed: Dict[str, dict] = {}
    for r in rows:
        expanded.append(r)
        if r["Principal Type"] != "Group":
            continue
        members = _group_members(r["Principal Id"], cache)
        if members is None:
            failed.setdefault(r["Principal Id"], r)
            continue
        for m in members:
            nr = dict(r)
            nr.update(
                {
                    "Principal Id": m["id"],
                    "Principal Name": m["name"],
                    "Principal Type": m["type"],
                    "User Principal Name": m["upn"],
                    "Via Group Id": r["Principal Id"],
                    "Via Group": r["Principal Name"],
                    "Is Guest": _is_guest(m["upn"]),
                }
            )
            expanded.append(nr)
    return expanded, list(failed.values())


def _model_security(dataset_id: str, workspace_id: str) -> Optional[dict]:
    """Roles, members, RLS and OLS of a semantic model (None when they cannot be read)."""

    from sempy_labs.tom import connect_semantic_model

    try:
        roles = []
        with connect_semantic_model(
            dataset=dataset_id, workspace=workspace_id, readonly=True
        ) as tom:
            for role in tom.model.Roles:
                rls_tables, ols = [], False
                for tp in role.TablePermissions:
                    if str(tp.FilterExpression or "").strip():
                        rls_tables.append(tp.Table.Name)
                    if str(tp.MetadataPermission) == "None":
                        ols = True
                    for cp in tp.ColumnPermissions:
                        if str(cp.MetadataPermission) == "None":
                            ols = True
                members = [
                    {
                        "name": str(m.MemberName or ""),
                        "id": _norm(getattr(m, "MemberID", "") or ""),
                    }
                    for m in role.Members
                ]
                roles.append(
                    {
                        "name": role.Name,
                        "permission": str(role.ModelPermission),
                        "rls_tables": rls_tables,
                        "ols": ols,
                        "members": members,
                    }
                )
        return {"roles": roles}
    except Exception:
        return None


def _member_matches(member: dict, principal_id: str, names: List[str]) -> bool:
    mid, mname = _norm(member.get("id")), _norm(member.get("name"))
    if principal_id and (
        mid == principal_id or mname.startswith(f"obj:{principal_id}@")
    ):
        return True
    return bool(mname) and mname in names


def _model_roles_rows(
    workspace_id: str, workspace_name: str, model: dict, security: dict
) -> List[dict]:
    rows = []
    for role in security.get("roles", []):
        flags = []
        if role["rls_tables"]:
            flags.append("RLS")
        if role["ols"]:
            flags.append("OLS")
        for m in role["members"]:
            name = m["name"]
            pid = m["id"]
            is_object = name.lower().startswith("obj:")
            if is_object:
                pid = pid or _norm(name[4:].split("@")[0])
            is_upn = "@" in name and not is_object
            rows.append(
                _row(
                    **{
                        "Workspace Id": workspace_id,
                        "Workspace Name": workspace_name,
                        "Item Id": _norm(model.get("id")),
                        "Item Name": model.get("displayName", ""),
                        "Item Type": "SemanticModel",
                        "Access Source": "Model role",
                        "Permission": role["name"]
                        + (f" ({', '.join(flags)})" if flags else ""),
                        "Principal Id": pid,
                        "Principal Name": name,
                        "Principal Type": (
                            "User" if is_upn else "Entra ID object" if is_object else ""
                        ),
                        "User Principal Name": name if is_upn else "",
                    }
                )
            )
    return rows


def _resolve_scope(scope: str) -> str:
    scope = str(scope or "workspace").lower()
    if scope not in ("workspace", "tenant"):
        raise ValueError(
            f"{icons.red_dot} Invalid scope '{scope}'. Valid options: 'workspace', 'tenant'."
        )
    if scope == "tenant" and not _is_fabric_admin():
        raise PermissionError(
            f"{icons.red_dot} The 'tenant' scope requires Fabric administrator permissions. "
            "Use scope='workspace' to audit the workspaces you manage."
        )
    return scope


def _collect(
    scope: str = "workspace",
    workspaces: Optional[str | UUID | List[str | UUID]] = None,
    expand_groups: bool = True,
    include_model_security: Optional[bool] = None,
) -> dict:
    """Gathers everything the auditor needs in one pass."""

    scope = _resolve_scope(scope)
    if workspaces is not None and not isinstance(workspaces, (list, tuple, set)):
        workspaces = [workspaces]

    targets: List[Tuple[str, str]] = []
    if scope == "workspace" or workspaces:
        for w in workspaces or [None]:
            name, wid = resolve_workspace_name_and_id(w)
            targets.append((_norm(wid), name))

    rows: List[dict] = []
    models: Dict[str, List[dict]] = {}
    names: Dict[str, str] = {}
    errors: List[dict] = []
    if scope == "workspace":
        for wid, name in targets:
            names[wid] = name
            try:
                r, items = _workspace_scope_rows(wid, name)
            except Exception as e:
                errors.append(
                    {"Workspace Id": wid, "Workspace Name": name, "Error": str(e)}
                )
                continue
            rows.extend(r)
            models[wid] = [i for i in items if i.get("type") == "SemanticModel"]
    else:
        rows, models, names = _tenant_scope([wid for wid, _ in targets] or None)

    if include_model_security is None:
        include_model_security = scope == "workspace" or bool(workspaces)

    security: Dict[str, Optional[dict]] = {}
    if include_model_security:
        for wid, ms in models.items():
            for m in ms:
                mid = _norm(m.get("id"))
                sec = _model_security(mid, wid)
                security[mid] = sec
                if sec:
                    rows.extend(_model_roles_rows(wid, names.get(wid, ""), m, sec))

    failed_groups: List[dict] = []
    if expand_groups:
        rows, failed_groups = _expand_groups(rows, {})

    access = (
        pd.DataFrame(rows, columns=list(ACCESS_COLUMNS))
        if rows
        else _create_dataframe(columns=ACCESS_COLUMNS)
    )
    return {
        "scope": scope,
        "access": access,
        "models": models,
        "security": security,
        "workspace_names": names,
        "failed_groups": failed_groups,
        "errors": errors,
        "widely_shared": _widely_shared() if scope == "tenant" else [],
    }


def _widely_shared() -> List[dict]:
    found = []
    for api, label in (
        ("publishedToWeb", "Published to web"),
        ("linksSharedToWholeOrganization", "Link shared with the whole organization"),
    ):
        try:
            for page in _base_api(
                request=f"/v1.0/myorg/admin/widelySharedArtifacts/{api}",
                uses_pagination=True,
                client="fabric_sp",
            ):
                for a in page.get("ArtifactAccessEntities", page.get("value", [])):
                    found.append(
                        {
                            "kind": label,
                            "id": _norm(a.get("artifactId")),
                            "name": a.get("displayName", ""),
                            "type": a.get("artifactType", ""),
                            "sharer": (a.get("sharer") or {}).get("emailAddress", ""),
                        }
                    )
        except Exception:
            continue
    return found


# --------------------------------------------------------------------------- #
# Risk rules
# --------------------------------------------------------------------------- #
def _names_of(df: pd.DataFrame) -> str:
    labels = (
        df["User Principal Name"]
        .where(df["User Principal Name"] != "", df["Principal Name"])
        .dropna()
        .drop_duplicates()
        .tolist()
    )
    text = ", ".join(labels[:_MAX_LISTED])
    if len(labels) > _MAX_LISTED:
        text += f" (+{len(labels) - _MAX_LISTED} more)"
    return text


def _model_risks(data: dict, people: pd.DataFrame, add) -> None:
    access: pd.DataFrame = data["access"]
    for ws_id, models in data["models"].items():
        ws_people = people[people["Workspace Id"] == ws_id]
        editors = ws_people[ws_people["Permission"].isin(_EDIT_ROLES)]
        viewers = ws_people[ws_people["Permission"] == "Viewer"]
        for m in models:
            mid = _norm(m.get("id"))
            if mid not in data["security"]:
                continue
            name = m.get("displayName", "")
            sec = data["security"][mid]
            if sec is None:
                add(
                    "Info",
                    "Model security",
                    "Roles could not be read (requires write permission on the model)",
                    "Run the audit as a workspace Admin / Member, or as the model owner, to check RLS / OLS.",
                    ws_id,
                    mid,
                    name,
                )
                continue
            secured = [r for r in sec["roles"] if r["rls_tables"] or r["ols"]]
            if not secured:
                continue

            users = editors[editors["Principal Type"] == "User"]
            if not users.empty:
                n = users["Principal Id"].nunique()
                add(
                    "High",
                    "Model security",
                    f"RLS / OLS does not apply to {_count(n, 'person', 'people')} who can edit the workspace",
                    "Row- and object-level security only filters Viewers. Give report consumers the Viewer role "
                    "(or app / item access) and keep Admin / Member / Contributor for model authors.",
                    ws_id,
                    mid,
                    name,
                    _names_of(users),
                    n,
                )

            for role in secured:
                if not role["members"]:
                    add(
                        "Medium",
                        "Model security",
                        f"Role '{role['name']}' has security filters but no members",
                        "Assign the intended security groups to the role, or delete it if it is unused.",
                        ws_id,
                        mid,
                        name,
                    )

            item_readers = access[
                (access["Item Id"] == mid)
                & (access["Access Source"] == "Item permission")
                & access["Principal Type"].isin(["User", "ServicePrincipal"])
            ]
            readers = pd.concat([viewers, item_readers], ignore_index=True)
            editor_ids = set(editors["Principal Id"])
            uncovered = []
            for pid, grp in readers.groupby("Principal Id"):
                if pid in editor_ids:
                    continue
                first = grp.iloc[0]
                names = [
                    n
                    for n in (
                        _norm(first["User Principal Name"]),
                        _norm(first["Principal Name"]),
                    )
                    if n
                ]
                group_ids = set(
                    access[
                        (access["Principal Id"] == pid) & (access["Via Group Id"] != "")
                    ]["Via Group Id"]
                )
                in_role = any(
                    _member_matches(mem, pid, names)
                    or any(_member_matches(mem, g, []) for g in group_ids)
                    for r in sec["roles"]
                    for mem in r["members"]
                )
                if not in_role:
                    uncovered.append(grp.iloc[[0]])
            if uncovered:
                u = pd.concat(uncovered, ignore_index=True)
                add(
                    "Medium",
                    "Model security",
                    f"{_count(len(u), 'person', 'people')} can read the model but {'is' if len(u) == 1 else 'are'} not in any role",
                    "With RLS in place, readers outside every role get an error or no data. Add them (or "
                    "their group) to a role, or remove their access.",
                    ws_id,
                    mid,
                    name,
                    _names_of(u),
                    len(u),
                )


def _workspace_risks(ws_roles: pd.DataFrame, people: pd.DataFrame, add) -> None:
    direct_ws = ws_roles[ws_roles["Via Group Id"] == ""]
    for ws_id in sorted(set(direct_ws["Workspace Id"])):
        ws = direct_ws[direct_ws["Workspace Id"] == ws_id]
        admins_direct = ws[ws["Permission"] == "Admin"]
        admin_groups = admins_direct[admins_direct["Principal Type"] == "Group"]
        admin_users = admins_direct[admins_direct["Principal Type"] == "User"]
        if admins_direct.empty:
            add(
                "High",
                "Ownership",
                "The workspace has no admin",
                "Assign an admin group (a Fabric admin can do this with sempy_labs.admin.add_user_to_workspace).",
                ws_id,
            )
        elif admin_groups.empty and len(admin_users) == 1:
            add(
                "Medium",
                "Ownership",
                "The workspace has a single admin",
                "If this person leaves, the workspace is orphaned. Add a security group (or a second admin) as Admin.",
                ws_id,
                principals=_names_of(admin_users),
                count=1,
            )

        effective_admins = people[
            (people["Workspace Id"] == ws_id) & (people["Permission"] == "Admin")
        ]
        n_admins = effective_admins["Principal Id"].nunique()
        if n_admins > 5:
            add(
                "Medium",
                "Least privilege",
                f"{n_admins:,} people are workspace admins",
                "Admins can delete the workspace and manage access. Keep 2-5 admins and give others Member / Contributor.",
                ws_id,
                principals=_names_of(effective_admins),
                count=n_admins,
            )

        direct_users = ws[ws["Principal Type"] == "User"]
        n_direct = direct_users["Principal Id"].nunique()
        if n_direct >= 5:
            add(
                "Low",
                "Governance",
                f"{n_direct:,} users are assigned to the workspace individually",
                "Assign security groups instead of individual users so access follows joiners / movers / leavers.",
                ws_id,
                principals=_names_of(direct_users),
                count=n_direct,
            )

        sp_admins = admins_direct[
            admins_direct["Principal Type"].str.startswith("ServicePrincipal")
        ]
        if not sp_admins.empty:
            add(
                "Low",
                "Least privilege",
                "A service principal is workspace admin",
                "Automation rarely needs Admin; Contributor or Member is usually sufficient.",
                ws_id,
                principals=_names_of(sp_admins),
                count=len(sp_admins),
            )


def _build_risks(data: dict) -> pd.DataFrame:
    access: pd.DataFrame = data["access"]
    risks: List[dict] = []

    def add(
        severity,
        category,
        finding,
        recommendation,
        ws_id="",
        item_id="",
        item_name="",
        principals=None,
        count=0,
    ):
        risks.append(
            {
                "Severity": severity,
                "Category": category,
                "Finding": finding,
                "Workspace Name": data["workspace_names"].get(ws_id, ""),
                "Workspace Id": ws_id,
                "Item Name": item_name,
                "Item Id": item_id,
                "Principals": principals or "",
                "Count": int(count),
                "Recommendation": recommendation,
            }
        )

    ws_roles = access[access["Access Source"] == "Workspace role"]
    people = ws_roles[
        ws_roles["Principal Type"].isin(
            ["User", "ServicePrincipal", "ServicePrincipalProfile"]
        )
    ]

    _model_risks(data, people, add)
    _workspace_risks(ws_roles, people, add)

    reshare = access[
        (access["Access Source"] == "Item permission")
        & access["Permission"].str.contains("Reshare", case=False, na=False)
        & (access["Principal Type"] == "User")
        & (access["Via Group Id"] == "")
    ]
    for (ws_id, item_id, item_name), grp in reshare.groupby(
        ["Workspace Id", "Item Id", "Item Name"]
    ):
        n = grp["Principal Id"].nunique()
        if n >= 5:
            add(
                "Low",
                "Sharing",
                f"{n:,} users can reshare this item",
                "Reshare lets recipients grant access onwards. Grant Read without Reshare, or share with "
                "a governed group.",
                ws_id,
                item_id,
                item_name,
                _names_of(grp),
                n,
            )

    guests = access[access["Is Guest"].astype(bool)]
    guest_editors = guests[
        (guests["Access Source"] == "Workspace role")
        & guests["Permission"].isin(_EDIT_ROLES)
    ]
    for ws_id, grp in guest_editors.groupby("Workspace Id"):
        add(
            "High",
            "External access",
            f"{_count(grp['Principal Id'].nunique(), 'guest user', 'guest users')} can edit the workspace",
            "Guests with edit roles can read all data and bypass RLS. Use Viewer or item-level access for "
            "external users.",
            ws_id,
            principals=_names_of(grp),
            count=grp["Principal Id"].nunique(),
        )
    other_guests = guests[
        ~guests["Principal Id"].isin(set(guest_editors["Principal Id"]))
    ]
    for ws_id, grp in other_guests.groupby("Workspace Id"):
        add(
            "Low",
            "External access",
            f"{_count(grp['Principal Id'].nunique(), 'guest user has', 'guest users have')} read access",
            "Review external access periodically (e.g. with Entra ID access reviews).",
            ws_id,
            principals=_names_of(grp),
            count=grp["Principal Id"].nunique(),
        )

    for w in data.get("widely_shared", []):
        add(
            "High" if w["kind"] == "Published to web" else "Medium",
            "Sharing",
            f"{w['kind']}: {w['type']} '{w['name']}'",
            "Publish to web makes the report public to anyone with the link; organization-wide links expose it "
            "to every user. Replace with targeted sharing unless intended.",
            item_id=w["id"],
            item_name=w["name"],
            principals=w["sharer"],
        )

    for g in data.get("failed_groups", []):
        add(
            "Info",
            "Coverage",
            f"Members of group '{g['Principal Name']}' could not be listed",
            "Group expansion uses Microsoft Graph and needs service principal authentication with "
            "GroupMember.Read.All; the group is audited as a single principal.",
            g["Workspace Id"],
            principals=g["Principal Name"],
        )
    for e in data.get("errors", []):
        add(
            "Info",
            "Coverage",
            "The workspace could not be audited",
            f"{e['Error']} Workspace roles can only be read by workspace Admins / Members (or a Fabric admin "
            "with scope='tenant').",
            e["Workspace Id"],
        )

    if not risks:
        return _create_dataframe(columns=RISK_COLUMNS)
    order = {"High": 0, "Medium": 1, "Low": 2, "Info": 3}
    df = pd.DataFrame(risks, columns=list(RISK_COLUMNS))
    df = df.drop_duplicates(subset=["Severity", "Finding", "Workspace Id", "Item Id"])
    df["_o"] = df["Severity"].map(order).fillna(9)
    return (
        df.sort_values(["_o", "Count"], ascending=[True, False])
        .drop(columns="_o")
        .reset_index(drop=True)
    )


def filter_principal_access(access: pd.DataFrame, principal) -> pd.DataFrame:
    """Rows of an effective-access dataframe which apply to a principal (directly or via a group)."""

    p = _norm(principal)
    if access.empty or not p:
        return access.iloc[0:0]
    mask = (
        (access["Principal Id"] == p)
        | (access["User Principal Name"].str.lower() == p)
        | (access["Principal Name"].str.lower() == p)
        | (access["Via Group Id"] == p)
        | (access["Via Group"].str.lower() == p)
    )
    return access[mask].reset_index(drop=True)


# --------------------------------------------------------------------------- #
# Public API
# --------------------------------------------------------------------------- #
@log
def list_effective_access(
    scope: str = "workspace",
    workspaces: Optional[str | UUID | List[str | UUID]] = None,
    expand_groups: bool = True,
    include_model_security: Optional[bool] = None,
) -> pd.DataFrame:
    """
    Shows who can access what: workspace roles, item permissions and semantic model role memberships,
    with security groups expanded to their (nested) members.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).
    Expanding groups uses Microsoft Graph and requires service principal authentication with ``GroupMember.Read.All``.

    Parameters
    ----------
    scope : str, default="workspace"
        'workspace' audits the given workspaces with the APIs available to workspace Admins / Members.
        'tenant' uses the Fabric admin APIs (Scanner API) and requires Fabric administrator permissions;
        when ``workspaces`` is None every active workspace in the tenant is audited.
    workspaces : str | uuid.UUID | typing.List[str | uuid.UUID], default=None
        The Fabric workspace name(s) or ID(s) to audit.
        Defaults to None which, for scope='workspace', resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    expand_groups : bool, default=True
        If True, adds a row for every (nested) member of each security group, with the group in 'Via Group'.
    include_model_security : bool, default=None
        If True, reads the roles of each semantic model (RLS / OLS and members) over XMLA.
        Defaults to None which reads them for scope='workspace' or when ``workspaces`` is given.

    Returns
    -------
    pandas.DataFrame
        One row per principal and access path. 'Access Source' is 'Workspace role', 'Item permission' or 'Model role'.
    """

    return _collect(scope, workspaces, expand_groups, include_model_security)["access"]


@log
def get_principal_access(
    principal: str | UUID,
    scope: str = "workspace",
    workspaces: Optional[str | UUID | List[str | UUID]] = None,
    expand_groups: bool = True,
) -> pd.DataFrame:
    """
    Shows everything a user, service principal or group can access, and through which path.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    principal : str | uuid.UUID
        The user principal name, display name or object ID of a user, service principal or group.
    scope : str, default="workspace"
        'workspace' audits the given workspaces with the APIs available to workspace Admins / Members.
        'tenant' uses the Fabric admin APIs (Scanner API) and requires Fabric administrator permissions;
        when ``workspaces`` is None every active workspace in the tenant is audited.
    workspaces : str | uuid.UUID | typing.List[str | uuid.UUID], default=None
        The Fabric workspace name(s) or ID(s) to search.
        Defaults to None which, for scope='workspace', resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    expand_groups : bool, default=True
        If True, access granted through security groups is included.

    Returns
    -------
    pandas.DataFrame
        The rows of :func:`list_effective_access` which apply to the principal.
    """

    access = list_effective_access(scope, workspaces, expand_groups)
    return filter_principal_access(access, principal)


@log
def list_access_risks(
    scope: str = "workspace",
    workspaces: Optional[str | UUID | List[str | UUID]] = None,
    expand_groups: bool = True,
    include_model_security: Optional[bool] = None,
) -> pd.DataFrame:
    """
    Audits access and returns security risks with a recommended fix for each.

    Checks include: row- / object-level security bypassed by people with edit roles, security roles without
    members, model readers who are not in any role, workspaces with no admin or a single admin, too many
    admins, individually assigned users, service principals as admins, guest users with edit or read access,
    users who can reshare items, and (tenant scope) items published to web or shared with the whole organization.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    scope : str, default="workspace"
        'workspace' audits the given workspaces with the APIs available to workspace Admins / Members.
        'tenant' uses the Fabric admin APIs (Scanner API) and requires Fabric administrator permissions;
        when ``workspaces`` is None every active workspace in the tenant is audited.
    workspaces : str | uuid.UUID | typing.List[str | uuid.UUID], default=None
        The Fabric workspace name(s) or ID(s) to audit.
        Defaults to None which, for scope='workspace', resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.
    expand_groups : bool, default=True
        If True, security groups are expanded to their (nested) members.
    include_model_security : bool, default=None
        If True, reads the roles of each semantic model (RLS / OLS and members) over XMLA.
        Defaults to None which reads them for scope='workspace' or when ``workspaces`` is given.

    Returns
    -------
    pandas.DataFrame
        One row per finding, ordered by severity ('High', 'Medium', 'Low', 'Info').
    """

    return _build_risks(
        _collect(scope, workspaces, expand_groups, include_model_security)
    )
