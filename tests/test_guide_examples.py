"""Run the guides' companion scripts against SDK result types, without network calls."""

from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import uuid4

import pytest

from examples import build_cif_properties_dataset as collection
from examples import crystal_pipeline as pipeline
from ouro.models.action import Action, AssetActions
from ouro.models.dataset import DatasetColumn, RowIngest


def action(**response):
    return Action(
        id=uuid4(),
        route_id=uuid4(),
        user_id=uuid4(),
        status="success",
        response=response,
        output_assets=[{"name": "file", "asset": {"id": str(uuid4())}}],
    )


def test_collection_reads_typed_actions_ingest_and_schema(tmp_path, capsys):
    client = Mock()
    client.files.search.return_value = [SimpleNamespace(id=uuid4(), name="sample")]
    client.assets.actions.return_value = AssetActions(
        as_input=[action(e_above_hull=0.02, predicted_stable=True)]
    )
    dataset = SimpleNamespace(id=uuid4(), row_ingest=RowIngest(inserted=1))
    client.datasets.create.return_value = dataset
    client.datasets.update.return_value = dataset
    client.datasets.schema.return_value = [
        DatasetColumn(
            name="file_id",
            type="uuid",
            semantic_type="reference",
            ref_kind="asset",
            asset_type="file",
        )
    ]
    args = ["--checkpoint", str(tmp_path / "sample.jsonl")]
    with patch.object(collection, "Ouro", return_value=client):
        assert collection.main(args + ["--dry-run"]) == 0
        client.datasets.create.assert_not_called()
        assert (
            collection.main(
                args
                + [
                    "--from-checkpoint",
                    "--batch-size",
                    "1",
                    "--visibility",
                    "private",
                    "--org-id",
                    str(uuid4()),
                    "--team-id",
                    str(uuid4()),
                ]
            )
            == 0
        )
    output = capsys.readouterr().out
    assert "inserted=2 skipped=0" in output
    assert "file_id: type=uuid semantic=reference" in output
    assert client.datasets.update.call_args.kwargs["data_mode"] == "append"


def test_collection_retries_only_failed_lookups(tmp_path):
    client = Mock()
    empty, failed = SimpleNamespace(id=uuid4()), SimpleNamespace(id=uuid4())
    client.files.search.return_value = [empty, failed]
    client.assets.actions.side_effect = [AssetActions(as_input=[]), TimeoutError()]
    checkpoint = tmp_path / "resume.jsonl"
    with pytest.raises(SystemExit, match="1 CIF"):
        collection.collect_properties(client, checkpoint=checkpoint, workers=1)

    client.assets.actions.reset_mock()
    client.assets.actions.side_effect = [
        AssetActions(as_input=[action(e_above_hull=0.1)])
    ]
    rows = collection.collect_properties(client, checkpoint=checkpoint, workers=1)
    assert client.assets.actions.call_count == 1
    assert client.assets.actions.call_args.args == (str(failed.id),)
    assert [row["file_id"] for row in rows] == [str(failed.id)]


@pytest.fixture
def pipeline_client(monkeypatch):
    client = Mock()
    client.routes.retrieve.return_value.route = SimpleNamespace(
        input_assets={"structure": {}}, output_assets={"file": {}}
    )
    monkeypatch.setattr(pipeline, "Ouro", lambda: client)
    monkeypatch.setenv("OURO_ORG_ID", str(uuid4()))
    monkeypatch.setenv("OURO_TEAM_ID", str(uuid4()))
    return client


ROUTES = ["generate", "relax", "score"]


def test_inspection_only(pipeline_client):
    pipeline.main(ROUTES)
    pipeline_client.routes.execute.assert_not_called()
    pipeline_client.datasets.create.assert_not_called()
    pipeline_client.posts.create.assert_not_called()


def test_unconverged_relaxation_stops_before_scoring(pipeline_client):
    pipeline_client.routes.execute.side_effect = [action(), action(converged=False)]
    with pytest.raises(RuntimeError, match="before scoring"):
        pipeline.main(ROUTES + ["--run"])
    assert pipeline_client.routes.execute.call_count == 2
    pipeline_client.datasets.create.assert_not_called()


def test_chain_passes_file_ids_and_drafts_actual_measurement(pipeline_client):
    generated, relaxed = action(), action(converged=True)
    score = action(e_above_hull=0.23, predicted_stable=False)
    pending = score.model_copy(update={"status": "in-progress"})
    pipeline_client.routes.execute.side_effect = [generated, relaxed, pending]
    pipeline_client.routes.poll_action.return_value = score
    pipeline_client.datasets.create.return_value = SimpleNamespace(
        id=uuid4(), web_url=None, row_ingest=RowIngest(inserted=1)
    )
    pipeline.main(ROUTES + ["--run", "--draft"])
    _, relax_call, score_call = pipeline_client.routes.execute.call_args_list
    assert relax_call.kwargs["input_assets"]["structure"] == pipeline.file_id(generated)
    assert score_call.kwargs["input_assets"]["structure"] == pipeline.file_id(relaxed)
    assert score_call.kwargs["body"]["include_phase_diagram"] is True
    table = pipeline_client.datasets.create.call_args.kwargs
    assert table["visibility"] == "private"
    assert table["data"][0]["passes_screen"] is False
    assert table["data"][0]["phase_diagram_file_id"] == pipeline.file_id(score)
    assert table["refs"]["score_action_id"] == "action"
    draft = pipeline_client.posts.create.call_args.kwargs
    assert draft["visibility"] == "private"
    assert str(score.id) in draft["content_markdown"]
    assert "0.23 eV/atom" in draft["content_markdown"]
