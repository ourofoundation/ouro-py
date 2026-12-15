import pytest
from pydantic import ValidationError

from ouro.models.asset import Asset
from ouro.models.route import RouteOutputAssetDeclaration
from ouro.utils.route_outputs import (
    ASSET_LINEAGE_ROLES,
    normalize_asset_lineage_role,
    resolve_route_output_role,
    resolve_route_outputs,
)


def test_output_without_a_source_is_new():
    assert resolve_route_output_role("variant", has_input=False, primary=True) == {
        "role": "new",
        "source": None,
    }


def test_undeclared_roles_follow_where_the_output_lands():
    assert resolve_route_output_role(has_input=True) == {"role": "result", "source": "input"}
    assert resolve_route_output_role(has_input=False) == {
        "role": "result",
        "source": "primary_output",
    }
    assert resolve_route_output_role(has_input=True, embedded=True) == {
        "role": "supporting",
        "source": "embedding_post",
    }


def test_declared_role_wins_once_there_is_a_source():
    assert resolve_route_output_role("variant", has_input=True)["role"] == "variant"
    assert resolve_route_output_role("bogus", has_input=True)["role"] == "result"
    assert resolve_route_output_role(["variant"], has_input=True)["role"] == "result"


def test_version_is_the_older_name_for_variant():
    assert ASSET_LINEAGE_ROLES == ("new", "variant", "result", "supporting")
    assert normalize_asset_lineage_role("version") == "variant"
    assert normalize_asset_lineage_role("variant") == "variant"
    assert normalize_asset_lineage_role("result") == "result"
    assert normalize_asset_lineage_role("bogus") == "bogus"
    assert normalize_asset_lineage_role(None) is None

    # a route spec that still declares it
    assert resolve_route_output_role("version", has_input=True) == {
        "role": "variant",
        "source": "input",
    }
    outputs = {"cif": {"asset_type": "file", "primary": True, "role": "version"}}
    assert [o["role"] for o in resolve_route_outputs(outputs)] == ["variant"]
    assert RouteOutputAssetDeclaration(asset_type="file", role="version").role == "variant"
    with pytest.raises(ValidationError):
        RouteOutputAssetDeclaration(asset_type="file", role="derived")


def test_declarations_carry_role():
    outputs = {
        "cif": {"asset_type": "file", "primary": True, "role": "variant"},
        "traj": {"asset_type": "file"},
    }
    assert [o["role"] for o in resolve_route_outputs(outputs)] == ["variant", None]
    assert RouteOutputAssetDeclaration(asset_type="file", role="result").role == "result"


def _asset_row(**extra):
    return {
        "id": "019f0000-0000-7000-8000-000000000001",
        "user_id": "019f0000-0000-7000-8000-000000000002",
        "org_id": "019f0000-0000-7000-8000-000000000003",
        "team_id": "019f0000-0000-7000-8000-000000000004",
        "visibility": "public",
        "asset_type": "file",
        "created_at": "2026-10-18T00:00:00Z",
        "last_updated": "2026-10-18T00:00:00Z",
        **extra,
    }


def test_asset_lineage_fields():
    asset = Asset.model_validate(
        _asset_row(
            lineage_role="variant",
            source_id="019f0000-0000-7000-8000-000000000005",
            family_id="019f0000-0000-7000-8000-000000000005",
        )
    )
    assert asset.lineage_role == "variant"
    assert str(asset.family_id).endswith("5")


def test_asset_from_an_older_server_reads_version_as_variant():
    assert Asset.model_validate(_asset_row(lineage_role="version")).lineage_role == "variant"
    assert Asset.model_validate(_asset_row(lineage_role="result")).lineage_role == "result"
    assert Asset.model_validate(_asset_row()).lineage_role is None
    assert Asset.model_validate(_asset_row(lineage_role=None)).lineage_role is None
    with pytest.raises(ValidationError):
        Asset.model_validate(_asset_row(lineage_role="derived"))


def _read_lineage(body, id):
    from types import SimpleNamespace

    import httpx

    from ouro.resources.assets import Assets

    requests = []

    class Response:
        status_code = 200
        is_success = True
        headers = {}
        request = httpx.Request("GET", "https://api.example.test")

        def json(self):
            return body

    def get(path, params=None):
        requests.append(path)
        return Response()

    ouro = SimpleNamespace(client=SimpleNamespace(get=get), websocket=None)
    return Assets(ouro).lineage(id), requests


def test_lineage_reads_sources_and_derived():
    def row(n, **extra):
        return {
            "id": f"019f0000-0000-7000-8000-00000000000{n}",
            "user_id": "019f0000-0000-7000-8000-000000000009",
            "org_id": "019f0000-0000-7000-8000-000000000009",
            "team_id": "019f0000-0000-7000-8000-000000000009",
            "visibility": "public",
            "asset_type": "file",
            "created_at": "2026-10-18T00:00:00Z",
            "last_updated": "2026-10-18T00:00:00Z",
            **extra,
        }

    body = {
        "data": {
            "asset": {
                "id": row(2)["id"],
                "asset_type": "file",
                "lineage_role": "variant",
                "source_id": row(1)["id"],
                "family_id": row(1)["id"],
                "run": None,
            },
            "sources": [row(1, lineage_role="new")],
            "latest_variant": row(4, lineage_role="variant", source_id=row(1)["id"]),
            "derived": [
                row(
                    3,
                    lineage_role="result",
                    source_id=row(2)["id"],
                    run={
                        "action_id": "019f0000-0000-7000-8000-000000000008",
                        "created_at": "2026-10-18T00:00:00Z",
                        "route": {"id": "r", "name": "Phonon dispersion"},
                    },
                )
            ],
            "truncated": False,
        },
        "error": None,
    }
    lineage, requests = _read_lineage(body, row(2)["id"])

    assert requests == [f"/assets/{row(2)['id']}/lineage"]
    assert lineage.asset.lineage_role == "variant"
    assert lineage.sources[0].lineage_role == "new"
    assert lineage.derived[0].lineage_role == "result"
    assert lineage.derived[0].run.route["name"] == "Phonon dispersion"
    assert str(lineage.latest_variant.id).endswith("4")
    assert lineage.latest_variant.lineage_role == "variant"

    # none after it: the key is there and null
    body["data"]["latest_variant"] = None
    lineage, _ = _read_lineage(body, row(2)["id"])
    assert lineage.latest_variant is None


def test_lineage_from_an_older_server():
    """Before the rename the server said ``version`` and ``latest_version``."""
    newest = _asset_row(lineage_role="version")
    body = {
        "data": {
            "asset": {
                "id": "019f0000-0000-7000-8000-000000000002",
                "asset_type": "file",
                "lineage_role": "version",
                "source_id": "019f0000-0000-7000-8000-000000000003",
                "family_id": "019f0000-0000-7000-8000-000000000003",
                "run": None,
            },
            "sources": [],
            "latest_version": newest,
            "derived": [],
            "truncated": False,
        },
        "error": None,
    }
    lineage, _ = _read_lineage(body, "019f0000-0000-7000-8000-000000000002")
    assert lineage.asset.lineage_role == "variant"
    assert str(lineage.latest_variant.id) == newest["id"]
    assert lineage.latest_variant.lineage_role == "variant"
    assert "latest_version" not in lineage.model_dump()

    # the new key wins when both are sent
    body["data"]["latest_variant"] = _asset_row(
        id="019f0000-0000-7000-8000-000000000007", lineage_role="variant"
    )
    lineage, _ = _read_lineage(body, "019f0000-0000-7000-8000-000000000002")
    assert str(lineage.latest_variant.id).endswith("7")
