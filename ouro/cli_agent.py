"""``ouro agent``: change an agent you control from your own tools.

``ouro agent pull hermes`` writes the agent's soul, heartbeat and curiosity
playbooks, skills and settings to a folder. Edit the files, then
``ouro agent propose hermes-ouro -m "..."`` sends what changed as one proposal
and prints where a controller reviews it on the web. Nothing reaches the agent
until it is approved. ``ouro agent proposal <id> --wait`` blocks until then.
"""

from __future__ import annotations

import argparse
import json
from typing import Any, Dict

EXIT_OK = 0
EXIT_REJECTED = 1
EXIT_NOTHING = 3  # nothing to propose
EXIT_WAIT_TIMEOUT = 124  # --timeout passed; still waiting for a decision


def _who(person: Any) -> str:
    if isinstance(person, dict):
        return f"@{person['username']}" if person.get("username") else person.get("name") or "someone"
    return "someone"


def _change_line(change: Dict[str, Any]) -> str:
    kind = change.get("kind")
    label = f"skill {change.get('name')}" if kind == "skill" else kind
    current = change.get("current") or {}
    if change.get("remove"):
        verb = "remove"
    elif kind != "settings" and "current" in change and current.get("text") is None:
        verb = "add"
    else:
        verb = "change"
    stale = "  (edited on Ouro since you pulled)" if change.get("stale") else ""
    return f"  {verb} {label}{stale}"


def _print_proposal(proposal: Dict[str, Any]) -> None:
    status = proposal.get("status")
    print(f"{proposal.get('proposal_id')}  {status}  {proposal.get('summary')}")
    for change in proposal.get("changes") or []:
        print(_change_line(change))
    if status == "pending":
        print(f"Review: {proposal.get('url')}")
    else:
        print(f"{status.capitalize()} by {_who(proposal.get('decided_by'))}")
        if proposal.get("comment"):
            print(f"Comment: {proposal['comment']}")


def _cmd_pull(ouro, args: argparse.Namespace) -> int:
    result = ouro.agents.pull(args.agent, args.path)
    if args.json:
        print(json.dumps(result))
        return EXIT_OK
    print(f"Pulled {args.agent} into {result['path']}:")
    for name in result["files"]:
        print(f"  {name}")
    print(
        "Edit these, then `ouro agent propose "
        f"{result['path']} -m \"what changed\"`. The agent doesn't read this folder."
    )
    return EXIT_OK


def _cmd_propose(ouro, args: argparse.Namespace) -> int:
    changes = ouro.agents.folder_changes(args.path)
    if not changes:
        print("Nothing changed since the pull.")
        return EXIT_NOTHING
    if args.dry_run:
        if args.json:
            print(json.dumps({"changes": changes}))
        else:
            for change in changes:
                print(_change_line(change))
        return EXIT_OK
    proposal = ouro.agents.propose_folder(args.path, args.message)
    if args.json:
        print(json.dumps(proposal))
        return EXIT_OK
    _print_proposal(proposal)
    print("A controller approves or rejects it there; nothing changes until then.")
    return EXIT_OK


def _cmd_proposal(ouro, args: argparse.Namespace) -> int:
    if args.wait:
        proposal = ouro.agents.wait_for_decision(
            args.proposal_id, timeout=args.timeout, interval=args.interval
        )
    else:
        proposal = ouro.agents.proposal(args.proposal_id)
    if args.json:
        print(json.dumps(proposal))
    else:
        _print_proposal(proposal)
    status = proposal.get("status")
    if status == "pending":
        return EXIT_WAIT_TIMEOUT if args.wait else EXIT_OK
    return EXIT_REJECTED if status == "rejected" else EXIT_OK


def _cmd_proposals(ouro, args: argparse.Namespace) -> int:
    proposals = ouro.agents.proposals(args.agent, status=args.status, limit=args.limit)
    if args.json:
        print(json.dumps(proposals))
        return EXIT_OK
    if not proposals:
        print("No proposals.")
    for proposal in proposals:
        print(
            f"{proposal.get('proposal_id')}  {proposal.get('status')}  "
            f"{proposal.get('summary')}"
        )
    return EXIT_OK


def add_agent_commands(commands: argparse._SubParsersAction) -> None:
    agent = commands.add_parser(
        "agent",
        help="Change an agent you control: pull its setup, propose changes",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    sub = agent.add_subparsers(dest="agent_command", required=True)

    pull = sub.add_parser("pull", help="Write the agent's setup to a folder")
    pull.add_argument("agent", help="The agent's username or id")
    pull.add_argument("path", nargs="?", help="Folder (default: ./<username>-ouro)")
    pull.set_defaults(func=_cmd_pull)

    propose = sub.add_parser(
        "propose", help="Propose what changed in a pulled folder"
    )
    propose.add_argument("path", help="A folder from `ouro agent pull`")
    propose.add_argument(
        "-m", "--message", help="One line on what the proposal changes"
    )
    propose.add_argument(
        "--dry-run", action="store_true", help="List the changes without sending them"
    )
    propose.set_defaults(func=_cmd_propose)

    proposal = sub.add_parser("proposal", help="Show a proposal's status")
    proposal.add_argument("proposal_id")
    proposal.add_argument(
        "--wait", action="store_true", help="Block until it is approved or rejected"
    )
    proposal.add_argument("--timeout", type=float, default=None)
    proposal.add_argument("--interval", type=float, default=10.0)
    proposal.set_defaults(func=_cmd_proposal)

    proposals = sub.add_parser("proposals", help="List an agent's proposals")
    proposals.add_argument("agent")
    proposals.add_argument("--status", choices=["pending", "approved", "rejected"])
    proposals.add_argument("--limit", type=int, default=20)
    proposals.set_defaults(func=_cmd_proposals)

    for command in (pull, propose, proposal, proposals):
        command.add_argument("--json", action="store_true", help="Print JSON")


def check_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    if (
        getattr(args, "agent_command", None) == "propose"
        and not args.dry_run
        and not (args.message or "").strip()
    ):
        parser.error("ouro agent propose needs -m \"what the proposal changes\"")
