"""Inspect or run a generate → relax → energy-above-hull pipeline.

See https://ouro.foundation/guides/chaining-routes-into-a-pipeline.
Pass three route URLs or IDs. Only --run executes routes (which may charge
your account) and creates a private dataset. --draft also writes a private post.
"""

import argparse
import json
import os

from ouro import Ouro


def file_id(action):
    asset = (action.final_data or {}).get("file")
    if not isinstance(asset, dict) or not asset.get("id"):
        raise RuntimeError(f"Action {action.id} returned no saved file")
    return str(asset["id"])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("generate", help="GGen generation route")
    parser.add_argument("relax", help="Materials relaxation route")
    parser.add_argument("score", help="Crystal DB energy-above-hull route")
    parser.add_argument("--formula", default="Fe2O3")
    parser.add_argument(
        "--run", action="store_true", help="Execute potentially paid routes"
    )
    parser.add_argument(
        "--draft", action="store_true", help="Also create a private post"
    )
    args = parser.parse_args(argv)
    if args.draft and not args.run:
        parser.error("--draft requires --run")
    ouro = Ouro()
    routes = [
        ouro.routes.retrieve(key) for key in (args.generate, args.relax, args.score)
    ]
    for index, route in enumerate(routes):
        spec = route.route
        print(route.name, route.web_url or route.id)
        if not spec or "file" not in (spec.output_assets or {}):
            parser.error(f"{route.name} must declare a 'file' output")
        if index and "structure" not in (spec.input_assets or {}):
            parser.error(f"{route.name} must accept a 'structure' input")
        print("Inputs:", spec.input_assets, "Outputs:", spec.output_assets)
    if not args.run:
        print(
            "Inspection only. Check each route's price and provider before using --run."
        )
        return

    org_id = os.environ.get("OURO_ORG_ID")
    team_id = os.environ.get("OURO_TEAM_ID")
    if not org_id or not team_id:
        parser.error("Set OURO_ORG_ID and OURO_TEAM_ID before running")
    destination = {"org_id": org_id, "team_id": team_id}

    def run(route, body, structure=None):
        action = ouro.routes.execute(
            route,
            body=body,
            input_assets={"structure": structure} if structure else None,
            output={"visibility": "private"},
            wait=False,
            **destination,
        )
        print(route.name, "action", action.id, flush=True)
        if action.is_pending:
            action = ouro.routes.poll_action(str(action.id), timeout=3600)
        if not action.is_success:
            raise RuntimeError(f"Action {action.id} ended with status {action.status}")
        return action

    generated = run(routes[0], {"formula": args.formula, "num_trials": 10})
    relaxed = run(
        routes[1],
        {"model": "orb-v3-conservative-inf-mpa", "fmax": 0.03, "optimize_cell": True},
        file_id(generated),
    )
    if relaxed.final_data.get("converged") is not True:
        raise RuntimeError(f"Check relaxation {relaxed.id} before scoring")
    scored = run(routes[2], {"include_phase_diagram": True}, file_id(relaxed))
    energy = scored.final_data["e_above_hull"]
    row = {
        "formula": args.formula,
        "e_above_hull": energy,
        "predicted_stable": scored.final_data["predicted_stable"],
        "passes_screen": energy <= 0.15,
        "generated_file_id": file_id(generated),
        "relaxed_file_id": file_id(relaxed),
        "phase_diagram_file_id": file_id(scored),
        "generate_action_id": str(generated.id),
        "relax_action_id": str(relaxed.id),
        "score_action_id": str(scored.id),
    }
    refs = {key: "file" for key in row if key.endswith("_file_id")}
    refs.update({key: "action" for key in row if key.endswith("_action_id")})
    dataset = ouro.datasets.create(
        name=f"{args.formula} screening result",
        data=[row],
        refs=refs,
        visibility="private",
        **destination,
    )
    print("Dataset", dataset.web_url or dataset.id)
    if dataset.row_ingest and dataset.row_ingest.skipped:
        raise RuntimeError(
            "The result row was skipped. Check the asset and action IDs."
        )
    print("Energy above hull (eV/atom)", energy, "passes screen", row["passes_screen"])
    if args.draft:
        embed = {
            "id": str(scored.route_id),
            "assetType": "route",
            "viewMode": "preview",
            "displayConfig": {"actionId": str(scored.id)},
        }
        post = ouro.posts.create(
            name=f"Screening {args.formula} for stability",
            content_markdown=(
                f"The predicted energy above hull for this [relaxed structure]"
                f"(file:{file_id(relaxed)}) was {energy} eV/atom. "
                f"See the [measurements](dataset:{dataset.id}) and "
                f"[phase diagram](file:{file_id(scored)}).\n\n"
                f"```assetComponent\n{json.dumps(embed)}\n```"
            ),
            visibility="private",
            **destination,
        )
        print("Draft", post.web_url or post.id)


if __name__ == "__main__":
    main()
