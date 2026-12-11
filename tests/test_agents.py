from __future__ import annotations

import json
from types import SimpleNamespace

import httpx
import pytest

from ouro.cli import main
from ouro.resources.agents import FOLDER_STATE, Agents

CONFIG = {
    "agent_id": "3838f275-3847-44a5-a6a4-09c6c4b336d4",
    "username": "hermes",
    "url": "https://ouro.test/agents/hermes",
    "documents": [
        {"kind": "soul", "name": "", "text": "Be kind.", "description": None, "hash": "s1", "managed": True},
        {"kind": "heartbeat", "name": "", "text": None, "description": None, "hash": None, "managed": False},
        {"kind": "skill", "name": "notes", "text": "Take notes.", "description": "When: writing", "hash": "k1", "managed": False},
    ],
    "settings": {"models": {"strong": "a/b"}},
    "settings_hash": "h1",
}


class _FakeClient:
    def __init__(self) -> None:
        self.sent: list[tuple[str, str, dict | None]] = []

    def _answer(self, method: str, path: str, data) -> httpx.Response:
        return httpx.Response(
            200,
            json={"data": data, "error": None},
            request=httpx.Request(method, "https://api.example.test" + path),
        )

    def get(self, path: str, params=None):
        self.sent.append(("GET", path, params))
        return self._answer("GET", path, CONFIG)

    def post(self, path: str, json=None):
        self.sent.append(("POST", path, json))
        return self._answer(
            "POST",
            path,
            {"proposal_id": "p1", "status": "pending", "url": "u", "changes": json["changes"], "summary": json["summary"]},
        )


@pytest.fixture
def agents():
    client = _FakeClient()
    return Agents(SimpleNamespace(client=client, websocket=None)), client


def test_pull_writes_what_runs_and_nothing_changed_yet(agents, tmp_path):
    resource, client = agents
    result = resource.pull("@hermes", tmp_path / "h")
    folder = tmp_path / "h"
    assert client.sent[0][1] == "/agents/hermes/config"
    assert (folder / "SOUL.md").read_text() == "Be kind.\n"
    assert not (folder / "HEARTBEAT.md").exists()  # nothing runs there
    assert '"When: writing"' in (folder / "skills/notes/SKILL.md").read_text()
    assert json.loads((folder / "settings.json").read_text()) == CONFIG["settings"]
    assert json.loads((folder / FOLDER_STATE).read_text())["agent_id"] == CONFIG["agent_id"]
    assert "SOUL.md" in result["files"]
    assert resource.folder_changes(folder) == []


def test_folder_changes_carry_base_hashes_and_removals(agents, tmp_path):
    resource, _ = agents
    folder = tmp_path / "h"
    resource.pull("hermes", folder)
    (folder / "SOUL.md").write_text("Be brief.\n")
    (folder / "skills/notes/SKILL.md").unlink()
    (folder / "skills/new").mkdir()
    (folder / "skills/new/SKILL.md").write_text('---\ndescription: "Use: tests"\n---\n\nBody\n')
    (folder / "HEARTBEAT.md").write_text("Check the queue.\n")
    settings = json.loads((folder / "settings.json").read_text())
    settings["models"]["strong"] = "c/d"
    (folder / "settings.json").write_text(json.dumps(settings))

    changes = resource.folder_changes(folder)
    assert {"kind": "soul", "text": "Be brief.", "base_hash": "s1"} in changes
    assert {"kind": "skill", "name": "notes", "remove": True} in changes
    assert {"kind": "skill", "name": "new", "text": "Body", "description": "Use: tests"} in changes
    assert {"kind": "heartbeat", "text": "Check the queue."} in changes
    assert {"kind": "settings", "settings": {"models": {"strong": "c/d"}}, "base_hash": "h1"} in changes


def test_propose_folder_sends_one_proposal(agents, tmp_path):
    resource, client = agents
    folder = tmp_path / "h"
    resource.pull("hermes", folder)
    assert resource.propose_folder(folder, "nothing") is None
    (folder / "SOUL.md").write_text("Be brief.\n")
    proposal = resource.propose_folder(folder, "Shorter")
    method, path, body = client.sent[-1]
    assert (method, path) == ("POST", f"/agents/{CONFIG['agent_id']}/proposals")
    assert body["summary"] == "Shorter" and len(body["changes"]) == 1
    assert proposal["proposal_id"] == "p1"


def test_propose_needs_a_message(capsys):
    with pytest.raises(SystemExit):
        main(["agent", "propose", "somewhere"])
    assert "needs -m" in capsys.readouterr().err
