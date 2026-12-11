"""Agents you control: read their setup and propose changes to it.

An agent claimed on Ouro runs on what its controllers keep there: its soul,
heartbeat and curiosity playbooks, its skills and its settings. Your own tools
change that by proposing; nothing reaches the agent until a controller
approves the proposal on the agent's page on the web.

The usual loop works on a folder:

    ouro.agents.pull("hermes", "hermes-ouro")       # write the setup to files
    # ... edit hermes-ouro/SOUL.md, skills/*/SKILL.md, settings.json ...
    proposal = ouro.agents.propose_folder("hermes-ouro", "Shorter answers")
    print(proposal["url"])                           # where it is reviewed
    ouro.agents.wait_for_decision(proposal["proposal_id"])

which is what ``ouro agent pull``, ``ouro agent propose`` and
``ouro agent proposal --wait`` run.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

from ouro._resource import SyncAPIResource

log: logging.Logger = logging.getLogger(__name__)

__all__ = ["Agents", "FOLDER_STATE"]

#: The file in a pulled folder that records what was pulled
FOLDER_STATE = ".ouro-agent.json"

DOCUMENT_FILES = {
    "soul": "SOUL.md",
    "heartbeat": "HEARTBEAT.md",
    "curiosity": "CURIOSITY.md",
}
SETTINGS_FILE = "settings.json"
SKILL_NAME = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_FRONTMATTER = re.compile(r"^---\r?\n([\s\S]*?)\r?\n---\r?\n?")


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _skill_file(description: Optional[str], body: str) -> str:
    # JSON-quoted, which is valid YAML whatever the line holds
    return f"---\ndescription: {json.dumps(description or '')}\n---\n\n{body.strip()}\n"


def _parse_skill(text: str) -> tuple[str, str]:
    """(description, body) from a SKILL.md."""
    match = _FRONTMATTER.match(text)
    if not match:
        return "", text.strip()
    line = re.search(r"^description:[ \t]*(.*)$", match.group(1), re.M)
    description = line.group(1).strip() if line else ""
    if description[:1] in ('"', "'"):
        try:
            description = json.loads(description) if description[0] == '"' else description[1:-1]
        except ValueError:
            description = description.strip("\"'")
    return description, text[match.end():].strip()


def _document_text(text: str) -> str:
    return text.strip() + "\n"


class Agents(SyncAPIResource):
    # -- The API ------------------------------------------------------------

    def config(self, agent: str) -> Dict[str, Any]:
        """The agent's setup: ``documents`` (each with ``kind``, ``name``,
        ``text``, ``description``, ``managed`` and its version ``hash``),
        ``settings`` and ``settings_hash``. ``agent`` is its id or username.

        Variable values and sign-in tokens are never included.
        """
        request = self.client.get(f"/agents/{_agent_path(agent)}/config")
        return self._handle_response(request)

    def propose(
        self, agent: str, summary: str, changes: List[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """Propose changes for a controller to approve on the web.

        Each change is one of::

            {"kind": "soul" | "heartbeat" | "curiosity", "text": ...}
            {"kind": "skill", "name": ..., "text": ..., "description": ...}
            {"kind": "skill", "name": ..., "remove": True}
            {"kind": "settings", "settings": {...}}   # the whole settings

        Add ``base_hash`` (from :meth:`config`) so a reviewer is warned when
        what you changed was edited since. Returns the proposal, with the
        ``url`` where it is reviewed.
        """
        request = self.client.post(
            f"/agents/{_agent_path(agent)}/proposals",
            json={"summary": summary, "changes": changes},
        )
        return self._handle_response(request)

    def proposals(
        self, agent: str, status: Optional[str] = None, limit: int = 50
    ) -> List[Dict[str, Any]]:
        """The agent's proposals, newest first; ``status`` is ``pending``,
        ``approved`` or ``rejected``."""
        params: Dict[str, Any] = {"limit": limit}
        if status:
            params["status"] = status
        request = self.client.get(
            f"/agents/{_agent_path(agent)}/proposals", params=params
        )
        return self._handle_response(request) or []

    def proposal(self, proposal_id: str) -> Dict[str, Any]:
        """One proposal: its ``status``, who decided and their ``comment``."""
        request = self.client.get(f"/agents/proposals/{proposal_id}")
        return self._handle_response(request)

    def wait_for_decision(
        self,
        proposal_id: str,
        timeout: Optional[float] = None,
        interval: float = 10.0,
    ) -> Dict[str, Any]:
        """Block until a controller approves or rejects the proposal.

        Returns it as it stands when decided, or when ``timeout`` seconds
        pass (still ``pending`` then).
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            proposal = self.proposal(proposal_id)
            if proposal.get("status") != "pending":
                return proposal
            if deadline is not None and time.monotonic() >= deadline:
                return proposal
            wait = interval
            if deadline is not None:
                wait = max(0.0, min(interval, deadline - time.monotonic()))
            time.sleep(wait)

    # -- Folders --------------------------------------------------------------

    def pull(
        self, agent: str, path: Union[str, Path, None] = None
    ) -> Dict[str, Any]:
        """Write the agent's setup to a folder (default ``./<username>-ouro``):
        ``SOUL.md``, ``HEARTBEAT.md``, ``CURIOSITY.md``, ``skills/<name>/SKILL.md``
        and ``settings.json``, plus ``.ouro-agent.json`` recording what was
        pulled. Pulling again replaces the files.

        The folder is a working copy: the agent never reads it. Returns
        ``{"path", "files", "agent_id", "username", "url"}``.
        """
        config = self.config(agent)
        folder = Path(path or f"{config.get('username') or config['agent_id']}-ouro")
        folder.mkdir(parents=True, exist_ok=True)

        files: Dict[str, Dict[str, Any]] = {}

        def write(relative: str, text: str, entry: Dict[str, Any]) -> None:
            target = folder / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text)
            files[relative] = {**entry, "sha256": _digest(text)}

        for doc in config.get("documents") or []:
            text = doc.get("text")
            if text is None:
                continue
            kind, name = doc["kind"], doc.get("name") or ""
            entry = {"kind": kind, "name": name, "base_hash": doc.get("hash")}
            if kind == "skill":
                if not SKILL_NAME.match(name):
                    continue
                write(
                    f"skills/{name}/SKILL.md",
                    _skill_file(doc.get("description"), text),
                    entry,
                )
            elif kind in DOCUMENT_FILES:
                write(DOCUMENT_FILES[kind], _document_text(text), entry)

        write(
            SETTINGS_FILE,
            json.dumps(config.get("settings") or {}, indent=2, sort_keys=True) + "\n",
            {"kind": "settings", "base_hash": config.get("settings_hash")},
        )

        state = {
            "agent_id": config["agent_id"],
            "username": config.get("username"),
            "url": config.get("url"),
            "files": files,
        }
        (folder / FOLDER_STATE).write_text(json.dumps(state, indent=2) + "\n")
        return {
            "path": str(folder),
            "files": sorted(files),
            "agent_id": config["agent_id"],
            "username": config.get("username"),
            "url": config.get("url"),
        }

    def folder_changes(self, path: Union[str, Path]) -> List[Dict[str, Any]]:
        """What changed in a pulled folder since the pull, as changes for
        :meth:`propose`. Reads only the folder."""
        folder = Path(path)
        state = _read_state(folder)
        pulled: Dict[str, Dict[str, Any]] = state.get("files") or {}
        changes: List[Dict[str, Any]] = []

        for relative, entry in sorted(pulled.items()):
            target = folder / relative
            kind = entry.get("kind")
            base = {"base_hash": entry.get("base_hash")} if entry.get("base_hash") else {}
            if not target.exists():
                if kind == "skill":
                    changes.append({"kind": "skill", "name": entry["name"], "remove": True})
                else:
                    log.warning("%s is gone; leaving it as it is on Ouro", relative)
                continue
            text = target.read_text()
            if _digest(text) == entry.get("sha256"):
                continue
            if kind == "settings":
                try:
                    settings = json.loads(text)
                except ValueError as exc:
                    raise ValueError(f"{relative} is not valid JSON: {exc}") from exc
                if not isinstance(settings, dict):
                    raise ValueError(f"{relative} must hold a JSON object")
                changes.append({"kind": "settings", "settings": settings, **base})
            elif kind == "skill":
                description, body = _parse_skill(text)
                changes.append(
                    {
                        "kind": "skill",
                        "name": entry["name"],
                        "text": body,
                        "description": description,
                        **base,
                    }
                )
            elif kind in DOCUMENT_FILES:
                changes.append({"kind": kind, "text": text.strip(), **base})

        # Documents and skills written after the pull
        for kind, filename in DOCUMENT_FILES.items():
            if filename not in pulled and (folder / filename).exists():
                text = (folder / filename).read_text()
                if text.strip():
                    changes.append({"kind": kind, "text": text.strip()})
        skills_dir = folder / "skills"
        if skills_dir.is_dir():
            for skill in sorted(skills_dir.glob("*/SKILL.md")):
                relative = f"skills/{skill.parent.name}/SKILL.md"
                if relative in pulled:
                    continue
                name = skill.parent.name
                if not SKILL_NAME.match(name):
                    raise ValueError(
                        f"skills/{name}: a skill's name is lowercase letters, "
                        "numbers, dashes and underscores"
                    )
                description, body = _parse_skill(skill.read_text())
                changes.append(
                    {"kind": "skill", "name": name, "text": body, "description": description}
                )
        return changes

    def propose_folder(
        self, path: Union[str, Path], summary: str
    ) -> Optional[Dict[str, Any]]:
        """Propose what changed in a pulled folder since the pull. None when
        nothing changed."""
        folder = Path(path)
        state = _read_state(folder)
        changes = self.folder_changes(folder)
        if not changes:
            return None
        return self.propose(state["agent_id"], summary, changes)


def _agent_path(agent: str) -> str:
    from urllib.parse import quote

    agent = str(agent).strip().lstrip("@")
    if not agent:
        raise ValueError("Name an agent by its id or username")
    return quote(agent, safe="")


def _read_state(folder: Path) -> Dict[str, Any]:
    state_file = folder / FOLDER_STATE
    if not state_file.exists():
        raise FileNotFoundError(
            f"{folder} has no {FOLDER_STATE}; run `ouro agent pull <agent> {folder}` first"
        )
    return json.loads(state_file.read_text())
