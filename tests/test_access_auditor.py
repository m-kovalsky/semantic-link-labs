"""Tests for the effective-access collection, risk rules and the Access Auditor widget flow."""

import pandas as pd
import pytest

from sempy_labs.security import _access as a

GROUP_ID = "11111111-1111-1111-1111-111111111111"


def _ws_role(permission, pid, name, ptype="User", upn="", ws="w1"):
    return a._row(
        **{
            "Workspace Id": ws,
            "Workspace Name": "Sales",
            "Item Type": "Workspace",
            "Access Source": "Workspace role",
            "Permission": permission,
            "Principal Id": pid,
            "Principal Name": name,
            "Principal Type": ptype,
            "User Principal Name": upn,
        }
    )


def _data(rows, roles=None, models=True, **extra):
    data = {
        "access": pd.DataFrame(rows, columns=list(a.ACCESS_COLUMNS)),
        "models": (
            {"w1": [{"id": "m1", "displayName": "Sales Model"}]} if models else {}
        ),
        "security": {"m1": {"roles": roles or []}} if models else {},
        "workspace_names": {"w1": "Sales"},
        "failed_groups": [],
        "errors": [],
        "widely_shared": [],
    }
    data.update(extra)
    return data


def _findings(df):
    return df["Finding"].tolist()


RLS_ROLE = {"name": "Region", "permission": "Read", "rls_tables": ["Geo"], "ols": False}


def test_scan_result_rows_cover_workspace_roles_power_bi_and_fabric_items():
    scan = {
        "workspaces": [
            {
                "id": "W1",
                "name": "Sales",
                "users": [
                    {
                        "groupUserAccessRight": "Admin",
                        "identifier": "ann@c.com",
                        "principalType": "User",
                        "graphId": "G1",
                    }
                ],
                "reports": [
                    {
                        "id": "R1",
                        "name": "Rep",
                        "users": [
                            {
                                "reportUserAccessRight": "ReadReshare",
                                "identifier": "bob@c.com",
                                "principalType": "User",
                                "graphId": "G2",
                            }
                        ],
                    }
                ],
                "datasets": [{"id": "D1", "name": "Model", "users": []}],
                "Lakehouse": [
                    {
                        "id": "L1",
                        "name": "LH",
                        "users": [
                            {
                                "artifactUserAccessRight": "ReadAll",
                                "identifier": "Team",
                                "principalType": "Group",
                                "graphId": "G3",
                            }
                        ],
                    }
                ],
            }
        ]
    }

    rows, models, names = a._scan_rows(scan)

    df = pd.DataFrame(rows)
    assert df[
        ["Item Type", "Access Source", "Permission", "Principal Id"]
    ].values.tolist() == [
        ["Workspace", "Workspace role", "Admin", "g1"],
        ["Report", "Item permission", "ReadReshare", "g2"],
        ["Lakehouse", "Item permission", "ReadAll", "g3"],
    ]
    assert df["User Principal Name"].tolist() == ["ann@c.com", "bob@c.com", ""]
    assert models == {"w1": [{"id": "D1", "displayName": "Model"}]}
    assert names == {"w1": "Sales"}


def test_group_rows_are_expanded_and_unreadable_groups_reported():
    rows = [
        _ws_role("Contributor", GROUP_ID, "Analysts", "Group"),
        _ws_role("Viewer", "22222222-2222-2222-2222-222222222222", "Secret", "Group"),
    ]
    cache = {
        GROUP_ID: [
            {
                "id": "u9",
                "name": "Cara",
                "upn": "cara_x.com#EXT#@c.onmicrosoft.com",
                "type": "User",
            }
        ],
        "22222222-2222-2222-2222-222222222222": None,
    }

    expanded, failed = a._expand_groups(rows, cache)

    member = expanded[1]
    assert (
        member["Principal Name"],
        member["Via Group"],
        member["Permission"],
        member["Is Guest"],
    ) == (
        "Cara",
        "Analysts",
        "Contributor",
        True,
    )
    assert [f["Principal Name"] for f in failed] == ["Secret"]


def test_rls_is_flagged_as_bypassed_for_workspace_editors():
    rows = [
        _ws_role("Admin", "u1", "Ann", upn="ann@c.com"),
        _ws_role("Contributor", "u2", "Bob", upn="bob@c.com"),
        _ws_role("Viewer", "u3", "Cy", upn="cy@c.com"),
    ]
    roles = [dict(RLS_ROLE, members=[{"name": "cy@c.com", "id": ""}])]

    risks = a._build_risks(_data(rows, roles))

    bypass = risks[risks["Finding"].str.startswith("RLS / OLS does not apply")].iloc[0]
    assert bypass["Severity"] == "High"
    assert bypass["Count"] == 2
    assert bypass["Principals"] == "ann@c.com, bob@c.com"
    assert not any("not in any role" in f for f in _findings(risks))


def test_readers_outside_every_role_are_flagged_unless_covered_by_a_group():
    rows, _ = a._expand_groups(
        [
            _ws_role("Admin", "u1", "Ann", upn="ann@c.com"),
            _ws_role("Admin", "g9", "Admins", "Group"),
            _ws_role("Viewer", GROUP_ID, "Readers", "Group"),
        ],
        {
            "g9": [],
            GROUP_ID: [
                {"id": "u5", "name": "Dee", "upn": "dee@c.com", "type": "User"},
                {"id": "u6", "name": "Eve", "upn": "eve@c.com", "type": "User"},
            ],
        },
    )
    item_reader = a._row(
        **{
            "Workspace Id": "w1",
            "Item Id": "m1",
            "Item Type": "SemanticModel",
            "Access Source": "Item permission",
            "Permission": "Read",
            "Principal Id": "u7",
            "Principal Name": "Fay",
            "Principal Type": "User",
            "User Principal Name": "fay@c.com",
        }
    )
    # The role holds the Readers group (by object id) and nobody else.
    roles = [dict(RLS_ROLE, members=[{"name": f"obj:{GROUP_ID}@tenant", "id": ""}])]

    risks = a._build_risks(_data(rows + [item_reader], roles))

    uncovered = risks[risks["Finding"].str.contains("not in any role")].iloc[0]
    assert uncovered["Finding"] == "1 person can read the model but is not in any role"
    assert uncovered["Principals"] == "fay@c.com"


def test_role_without_members_and_unreadable_models_are_reported():
    rows = [_ws_role("Admin", "g1", "Admins", "Group")]

    empty = a._build_risks(_data(rows, [dict(RLS_ROLE, members=[])]))
    unreadable = a._build_risks(dict(_data(rows), security={"m1": None}))

    assert "Role 'Region' has security filters but no members" in _findings(empty)
    assert unreadable.iloc[0]["Severity"] == "Info"
    assert "Roles could not be read" in unreadable.iloc[0]["Finding"]


@pytest.mark.parametrize(
    "rows,expected",
    [
        (
            [_ws_role("Admin", "u1", "Ann", upn="ann@c.com")],
            "The workspace has a single admin",
        ),
        (
            [_ws_role("Member", "u1", "Ann", upn="ann@c.com")],
            "The workspace has no admin",
        ),
        (
            [_ws_role("Admin", f"u{i}", f"U{i}", upn=f"u{i}@c.com") for i in range(6)],
            "6 people are workspace admins",
        ),
        (
            [_ws_role("Admin", "g1", "Admins", "Group")]
            + [
                _ws_role("Viewer", f"u{i}", f"U{i}", upn=f"u{i}@c.com")
                for i in range(5)
            ],
            "5 users are assigned to the workspace individually",
        ),
        (
            [
                _ws_role("Admin", "g1", "Admins", "Group"),
                _ws_role("Admin", "s1", "Deployer", "ServicePrincipal"),
            ],
            "A service principal is workspace admin",
        ),
        (
            [
                _ws_role("Admin", "g1", "Admins", "Group"),
                _ws_role("Member", "u9", "Gus", upn="gus_x.com#EXT#@c.onmicrosoft.com"),
            ],
            "1 guest user can edit the workspace",
        ),
    ],
)
def test_workspace_governance_findings(rows, expected):
    risks = a._build_risks(_data(rows, models=False))

    assert expected in _findings(risks)


def test_tenant_findings_include_widely_shared_items_and_coverage_gaps():
    data = _data(
        [_ws_role("Admin", "g1", "Admins", "Group")],
        models=False,
        widely_shared=[
            {
                "kind": "Published to web",
                "id": "r1",
                "name": "Public",
                "type": "Report",
                "sharer": "ann@c.com",
            }
        ],
        errors=[{"Workspace Id": "w1", "Workspace Name": "Sales", "Error": "403."}],
    )

    risks = a._build_risks(data)

    assert risks.iloc[0]["Finding"] == "Published to web: Report 'Public'"
    assert risks.iloc[0]["Severity"] == "High"
    assert risks.iloc[-1]["Finding"] == "The workspace could not be audited"


def test_principal_filter_matches_ids_upns_and_groups():
    rows, _ = a._expand_groups(
        [
            _ws_role("Viewer", GROUP_ID, "Readers", "Group"),
            _ws_role("Admin", "u1", "Ann", upn="Ann@C.com"),
        ],
        {GROUP_ID: [{"id": "u5", "name": "Dee", "upn": "dee@c.com", "type": "User"}]},
    )
    access = pd.DataFrame(rows, columns=list(a.ACCESS_COLUMNS))

    assert a.filter_principal_access(access, "ANN@c.com")["Principal Id"].tolist() == [
        "u1"
    ]
    assert a.filter_principal_access(access, "readers")["Principal Name"].tolist() == [
        "Readers",
        "Dee",
    ]
    assert a.filter_principal_access(access, "").empty


def test_tenant_scope_requires_fabric_admin(monkeypatch):
    monkeypatch.setattr(a, "_is_fabric_admin", lambda: False)

    with pytest.raises(PermissionError, match="Fabric administrator"):
        a._resolve_scope("tenant")
    with pytest.raises(ValueError, match="Invalid scope"):
        a._resolve_scope("org")


# --------------------------------------------------------------------------- #
# Widget flow
# --------------------------------------------------------------------------- #
@pytest.fixture
def auditor(monkeypatch):
    pytest.importorskip("anywidget")
    import IPython.display
    import sempy_labs._helper_functions as hf
    import sempy_labs._ui_components as ui
    from sempy_labs.security import _access_auditor as aa

    shown = {}
    monkeypatch.setattr(IPython.display, "display", lambda w: shown.setdefault("w", w))
    monkeypatch.setattr(
        hf, "resolve_workspace_name_and_id", lambda w=None: ("Sales", "w1")
    )
    monkeypatch.setattr(
        ui, "list_picker_workspaces", lambda wid, name: [{"id": "w1", "name": "Sales"}]
    )
    monkeypatch.setattr(a, "_is_fabric_admin", lambda: False)
    monkeypatch.setattr(
        a,
        "_workspace_scope_rows",
        lambda wid, name: (
            [
                _ws_role("Admin", "u1", "Ann", upn="ann@c.com"),
                _ws_role("Viewer", GROUP_ID, "Readers", "Group"),
            ],
            [{"id": "m1", "displayName": "Sales Model", "type": "SemanticModel"}],
        ),
    )
    monkeypatch.setattr(
        a, "_model_security", lambda mid, wid: {"roles": [dict(RLS_ROLE, members=[])]}
    )
    expanded = []

    def graph(request, client, uses_pagination=False):
        assert client == "graph"
        expanded.append(request.split("/")[1])
        return [
            {
                "value": [
                    {
                        "@odata.type": "#microsoft.graph.user",
                        "id": "u5",
                        "displayName": "Dee",
                        "userPrincipalName": "dee@c.com",
                    }
                ]
            }
        ]

    monkeypatch.setattr(a, "_base_api", graph)

    aa.access_auditor()
    w = shown["w"]

    def act(**payload):
        w.pending_action = payload
        w.run = w.run + 1

    return w, act, expanded


def test_auditor_plans_role_and_group_steps_after_collecting_access(auditor):
    w, act, expanded = auditor

    act(action="init")
    act(
        action="audit",
        config={"scope": "workspace", "workspaces": [{"id": "w1", "name": "Sales"}]},
    )
    labels = []
    while not w.progress.get("done"):
        labels.append(w.progress["label"])
        act(action="step", job=w.progress["job"])

    assert w.is_admin == "no"
    assert labels == [
        "Reading access for 'Sales'",
        "Planning the audit",
        "Reading roles of 'Sales Model'",
        "Listing security groups",
        "Expanding group 'Readers'",
    ]
    assert expanded == [GROUP_ID]
    assert w.screen == "results"
    principals = {p["Principal"]: p for p in w.results["principals"]}
    assert principals["dee@c.com"]["Via Groups"] == "Readers"
    assert "Role 'Region' has security filters but no members" in [
        r["Finding"] for r in w.results["risks"]
    ]


def test_auditor_rejects_tenant_scope_for_non_admins(auditor):
    w, act, _ = auditor

    act(action="audit", config={"scope": "tenant", "workspaces": []})

    assert w.screen == "setup"
    assert "administrator" in w.status["message"]
