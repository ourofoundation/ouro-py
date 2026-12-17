from uuid import uuid4

from ouro.models.action import Action
from ouro.models.asset import AssetRef
from ouro.models.quest import Entry


def test_action_keeps_both_versions():
    asset = AssetRef(id=uuid4(), version=5)
    link = {"name": "sample", "asset_version": 3, "asset": asset.model_dump()}
    run = Action(
        id=uuid4(), user_id=uuid4(), route_id=uuid4(), status="success",
        input_assets=[link], output_assets=[link],
    )
    for key in ("input_assets", "output_assets"):
        row = run.model_dump()[key][0]
        assert row["asset_version"] == 3
        assert row["asset"]["version"] == 5


def test_entry_preserves_pinned_and_legacy_references():
    refs = {
        "sample": {"asset_id": str(uuid4()), "asset_type": "file", "asset_version": 3},
        "legacy": {"asset_id": str(uuid4()), "asset_type": "dataset"},
    }
    assert Entry(assets=refs).model_dump(mode="json")["assets"] == refs


def test_action_preserves_unavailable_slots_and_execution_settings():
    revision = uuid4()
    slot = {"name": "report", "asset_id": None, "asset_version": 2, "freshness": "unavailable"}
    run = Action(
        id=uuid4(), user_id=uuid4(), route_id=uuid4(), status="success",
        route_revision=revision, freshness="unavailable", output_assets=[slot],
        effective_parameters={"body": {"enabled": False}},
    )
    assert run.freshness == "unavailable"
    assert run.route_revision == revision
    assert run.output_assets == [slot]
    assert run.effective_parameters["body"]["enabled"] is False
