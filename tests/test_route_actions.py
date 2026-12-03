from __future__ import annotations

import io
import json
import unittest
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import patch

import httpx
from ouro import cli
from ouro._exceptions import ExternalServiceError, InternalServerError, RouteExecutionError
from ouro.models.action import Action
from ouro.resources.assets import Assets
from ouro.resources.routes import Routes


ROUTE_ID = "00000000-0000-0000-0000-000000000010"
ACTION_ID = "00000000-0000-0000-0000-000000000001"


def _route_payload(**route) -> dict:
    return {
        "id": ROUTE_ID,
        "user_id": "00000000-0000-0000-0000-000000000011",
        "org_id": "00000000-0000-0000-0000-000000000012",
        "team_id": "00000000-0000-0000-0000-000000000013",
        "parent_id": "00000000-0000-0000-0000-000000000014",
        "asset_type": "route",
        "name": "Predict",
        "visibility": "public",
        "created_at": "2026-01-01T00:00:00+00:00",
        "last_updated": "2026-01-01T00:00:00+00:00",
        "route": {"method": "POST", "path": "/predict", **route},
    }


def _action(status: str, **overrides) -> dict:
    return {
        "id": ACTION_ID,
        "route_id": ROUTE_ID,
        "user_id": "00000000-0000-0000-0000-000000000003",
        "status": status,
        **overrides,
    }


class _FakeResponse:
    def __init__(self, body: dict, *, status_code: int = 200) -> None:
        self._body = body
        self.status_code = status_code
        self.is_success = 200 <= status_code < 300
        self.headers = {}
        self.request = httpx.Request("POST", "https://api.example.test")

    def json(self):
        return self._body


class _FakeClient:
    def __init__(self, responses: list[_FakeResponse]) -> None:
        self._responses = responses
        self.requests: list[dict] = []

    def get(self, path: str, params=None):
        self.requests.append({"path": path, "params": params})
        return self._responses.pop(0)

    def post(self, path: str, json=None, timeout=None, headers=None):
        self.requests.append(
            {"path": path, "json": json, "timeout": timeout, "headers": headers}
        )
        return self._responses.pop(0)


class _FakeOuro:
    def __init__(self, responses: list[_FakeResponse]) -> None:
        self.client = _FakeClient(responses)
        self.websocket = None
        self.user = SimpleNamespace(
            user_id="00000000-0000-0000-0000-000000000003"
        )
        self.assets = Assets(self)

    def _make_status_error(self, err_msg: str, *, body, response, status_override=None):
        return InternalServerError(err_msg, response=response, body=body)

    def _check_organization(self, org_id) -> None:
        self.checked_org_id = org_id


class TestRouteActions(unittest.TestCase):
    def test_list_actions_returns_action_models_with_pagination(self) -> None:
        ouro = _FakeOuro(
            [
                _FakeResponse(
                    {
                        "data": {
                            "id": "00000000-0000-0000-0000-000000000010",
                            "user_id": "00000000-0000-0000-0000-000000000011",
                            "org_id": "00000000-0000-0000-0000-000000000012",
                            "team_id": "00000000-0000-0000-0000-000000000013",
                            "parent_id": "00000000-0000-0000-0000-000000000014",
                            "asset_type": "route",
                            "name": "Predict",
                            "visibility": "public",
                            "created_at": "2026-01-01T00:00:00+00:00",
                            "last_updated": "2026-01-01T00:00:00+00:00",
                        }
                    }
                ),
                _FakeResponse(
                    {
                        "data": [
                            {
                                "id": "00000000-0000-0000-0000-000000000001",
                                "route_id": "00000000-0000-0000-0000-000000000002",
                                "user_id": "00000000-0000-0000-0000-000000000003",
                                "status": "success",
                            }
                        ],
                        "pagination": {"hasMore": False},
                    }
                ),
            ]
        )

        page = Routes(ouro).list_actions(
            "00000000-0000-0000-0000-000000000010",
            include_other_users=True,
            status=["queued", "in-progress"],
            limit=5,
        )

        self.assertEqual(page[0].status, "success")
        self.assertFalse(page.has_more)
        self.assertEqual(
            ouro.client.requests[1],
            {
                "path": (
                    "/services/00000000-0000-0000-0000-000000000014/"
                    "routes/00000000-0000-0000-0000-000000000010/actions"
                ),
                "params": {
                    "global": "true",
                    "status": "queued,in-progress",
                    "limit": 5,
                    "offset": 0,
                },
            },
        )

    def test_list_actions_takes_a_route_it_already_has(self) -> None:
        from ouro.models import Route

        route = Route.model_validate(_route_payload())
        ouro = _FakeOuro([_FakeResponse({"data": [], "pagination": {"hasMore": False}})])

        Routes(ouro).list_actions(route)

        # One request: the actions, no route lookup first
        self.assertEqual(len(ouro.client.requests), 1)
        self.assertTrue(ouro.client.requests[0]["path"].endswith(f"/routes/{ROUTE_ID}/actions"))

    def test_get_action_logs_sends_server_side_sort_order(self) -> None:
        ouro = _FakeOuro(
            [
                _FakeResponse(
                    {
                        "data": [
                            {
                                "id": "00000000-0000-0000-0000-000000000002",
                                "action_id": "00000000-0000-0000-0000-000000000001",
                                "level": "info",
                                "message": "first",
                            },
                            {
                                "id": "00000000-0000-0000-0000-000000000003",
                                "action_id": "00000000-0000-0000-0000-000000000001",
                                "level": "info",
                                "message": "second",
                            },
                        ],
                        "pagination": {"hasMore": False},
                    }
                )
            ]
        )

        page = Routes(ouro).get_action_logs(
            "00000000-0000-0000-0000-000000000001",
            chronological=True,
        )

        self.assertEqual([log.message for log in page], ["first", "second"])
        self.assertEqual(
            ouro.client.requests[0]["path"],
            "/actions/00000000-0000-0000-0000-000000000001/logs",
        )
        self.assertEqual(ouro.client.requests[0]["params"]["sort_order"], "asc")

    def test_execute_sends_keyed_input_assets_and_parameters(self) -> None:
        ouro = _FakeOuro(
            [
                _FakeResponse(
                    {
                        "data": {
                            "id": "00000000-0000-0000-0000-000000000010",
                            "user_id": "00000000-0000-0000-0000-000000000011",
                            "org_id": "00000000-0000-0000-0000-000000000012",
                            "team_id": "00000000-0000-0000-0000-000000000013",
                            "parent_id": "00000000-0000-0000-0000-000000000014",
                            "asset_type": "route",
                            "name": "Predict",
                            "visibility": "public",
                            "created_at": "2026-01-01T00:00:00+00:00",
                            "last_updated": "2026-01-01T00:00:00+00:00",
                        }
                    }
                ),
                _FakeResponse(
                    {
                        "data": {"responseData": {"ok": True}},
                        "action": {
                            "id": "00000000-0000-0000-0000-000000000001",
                            "route_id": "00000000-0000-0000-0000-000000000010",
                            "user_id": "00000000-0000-0000-0000-000000000003",
                            "status": "success",
                        },
                        "metadata": {},
                    }
                ),
            ]
        )

        action = Routes(ouro).execute(
            "00000000-0000-0000-0000-000000000010",
            body={"temperature": 300},
            params={"sample_id": "abc"},
            assets={"structure": "00000000-0000-0000-0000-000000000020"},
        )

        self.assertEqual(action.response, {"ok": True})
        self.assertEqual(
            ouro.client.requests[1]["json"]["config"]["input_assets"],
            {
                "structure": {
                    "assetId": "00000000-0000-0000-0000-000000000020"
                }
            },
        )
        self.assertEqual(
            ouro.client.requests[1]["json"]["config"]["parameters"],
            {"sample_id": "abc"},
        )

    def test_execute_uploads_local_paths_as_scratch_inputs(self) -> None:
        from pathlib import Path

        ouro = _FakeOuro(
            [
                _FakeResponse({"data": _route_payload()}),
                _FakeResponse(
                    {
                        "data": {"responseData": {"ok": True}},
                        "action": _action("success"),
                        "metadata": {},
                    }
                ),
            ]
        )
        uploaded = []
        ouro.files = SimpleNamespace(
            upload_input=lambda path: uploaded.append(path)
            or {"upload_id": "files/u/scratch/a.cif", "file_name": "Fe2P.cif"}
        )

        Routes(ouro).execute(
            ROUTE_ID,
            input_assets={
                "structure": Path("Fe2P.cif"),
                "reference": {"upload_id": "files/u/scratch/b.cif"},
            },
        )

        self.assertEqual(uploaded, [Path("Fe2P.cif")])
        self.assertEqual(
            ouro.client.requests[1]["json"]["config"]["input_assets"],
            {
                "structure": {
                    "upload_id": "files/u/scratch/a.cif",
                    "file_name": "Fe2P.cif",
                },
                "reference": {"upload_id": "files/u/scratch/b.cif"},
            },
        )

    def test_execute_warns_for_caller_side_input_asset_metadata(self) -> None:
        ouro = _FakeOuro(
            [
                _FakeResponse(
                    {
                        "data": {
                            "id": "00000000-0000-0000-0000-000000000010",
                            "user_id": "00000000-0000-0000-0000-000000000011",
                            "org_id": "00000000-0000-0000-0000-000000000012",
                            "team_id": "00000000-0000-0000-0000-000000000013",
                            "parent_id": "00000000-0000-0000-0000-000000000014",
                            "asset_type": "route",
                            "name": "Predict",
                            "visibility": "public",
                            "created_at": "2026-01-01T00:00:00+00:00",
                            "last_updated": "2026-01-01T00:00:00+00:00",
                        }
                    }
                ),
                _FakeResponse(
                    {
                        "data": {"responseData": {"ok": True}},
                        "action": {
                            "id": "00000000-0000-0000-0000-000000000001",
                            "route_id": "00000000-0000-0000-0000-000000000010",
                            "user_id": "00000000-0000-0000-0000-000000000003",
                            "status": "success",
                        },
                        "metadata": {},
                    }
                ),
            ]
        )

        with self.assertWarnsRegex(
            DeprecationWarning,
            "Declare asset type on the route",
        ):
            Routes(ouro).execute(
                "00000000-0000-0000-0000-000000000010",
                input_assets={
                    "structure": {
                        "assetId": "00000000-0000-0000-0000-000000000020",
                        "assetType": "file",
                    }
                },
            )

        self.assertEqual(
            ouro.client.requests[1]["json"]["config"]["input_assets"],
            {
                "structure": {
                    "assetId": "00000000-0000-0000-0000-000000000020",
                    "assetType": "file",
                }
            },
        )

    def test_action_final_data_includes_keyed_output_assets(self) -> None:
        action = Action(
            id="00000000-0000-0000-0000-000000000001",
            route_id="00000000-0000-0000-0000-000000000010",
            user_id="00000000-0000-0000-0000-000000000003",
            status="success",
            response={"ok": True},
            output_assets=[
                {
                    "name": "report",
                    "asset": {
                        "id": "00000000-0000-0000-0000-000000000020",
                        "asset_type": "post",
                    },
                }
            ],
        )

        self.assertEqual(
            action.final_data,
            {
                "ok": True,
                "report": {
                    "id": "00000000-0000-0000-0000-000000000020",
                    "asset_type": "post",
                },
            },
        )

    def test_execute_preserves_failed_route_action_envelope(self) -> None:
        ouro = _FakeOuro(
            [
                _FakeResponse(
                    {
                        "data": {
                            "id": "00000000-0000-0000-0000-000000000010",
                            "user_id": "00000000-0000-0000-0000-000000000011",
                            "org_id": "00000000-0000-0000-0000-000000000012",
                            "team_id": "00000000-0000-0000-0000-000000000013",
                            "parent_id": "00000000-0000-0000-0000-000000000014",
                            "asset_type": "route",
                            "name": "Predict",
                            "visibility": "public",
                            "created_at": "2026-01-01T00:00:00+00:00",
                            "last_updated": "2026-01-01T00:00:00+00:00",
                        }
                    }
                ),
                _FakeResponse(
                    {
                        "data": None,
                        "action": {
                            "id": "00000000-0000-0000-0000-000000000001",
                            "route_id": "00000000-0000-0000-0000-000000000010",
                            "user_id": "00000000-0000-0000-0000-000000000003",
                            "status": "error",
                            "response": {
                                "error": {
                                    "message": "Service unavailable",
                                    "status": 503,
                                }
                            },
                        },
                        "metadata": None,
                        "error": {
                            "message": "Service unavailable",
                            "status": 503,
                        },
                    },
                    status_code=503,
                ),
            ]
        )

        action = Routes(ouro).execute("00000000-0000-0000-0000-000000000010")

        self.assertEqual(action.status, "error")
        self.assertEqual(
            action.response,
            {"error": {"message": "Service unavailable", "status": 503}},
        )

    def test_execute_fills_minimal_failed_route_action_envelope(self) -> None:
        ouro = _FakeOuro(
            [
                _FakeResponse(
                    {
                        "data": {
                            "id": "00000000-0000-0000-0000-000000000010",
                            "user_id": "00000000-0000-0000-0000-000000000011",
                            "org_id": "00000000-0000-0000-0000-000000000012",
                            "team_id": "00000000-0000-0000-0000-000000000013",
                            "parent_id": "00000000-0000-0000-0000-000000000014",
                            "asset_type": "route",
                            "name": "Predict",
                            "visibility": "public",
                            "created_at": "2026-01-01T00:00:00+00:00",
                            "last_updated": "2026-01-01T00:00:00+00:00",
                        }
                    }
                ),
                _FakeResponse(
                    {
                        "data": None,
                        "action": {
                            "id": "00000000-0000-0000-0000-000000000001",
                            "status": "error",
                            "response": {
                                "error": {"message": "Not Found", "status": 404}
                            },
                        },
                        "metadata": None,
                        "error": {"message": "Not Found", "status": 404},
                    },
                    status_code=404,
                ),
            ]
        )

        action = Routes(ouro).execute("00000000-0000-0000-0000-000000000010")

        self.assertEqual(
            str(action.route_id), "00000000-0000-0000-0000-000000000010"
        )
        self.assertEqual(
            str(action.user_id), "00000000-0000-0000-0000-000000000003"
        )
        self.assertEqual(action.status, "error")

    def test_poll_action_raises_external_service_error(self) -> None:
        ouro = _FakeOuro(
            [
                _FakeResponse(
                    {
                        "data": {
                            "id": "00000000-0000-0000-0000-000000000001",
                            "route_id": "00000000-0000-0000-0000-000000000010",
                            "user_id": "00000000-0000-0000-0000-000000000003",
                            "status": "error",
                            "response": {
                                "statusCode": 503,
                                "error": {
                                    "type": "external_service_error",
                                    "code": "external_service_error",
                                    "message": "Service unavailable",
                                    "status": 503,
                                    "retryable": True,
                                },
                            },
                        }
                    }
                )
            ]
        )

        with self.assertRaises(ExternalServiceError) as ctx:
            Routes(ouro).poll_action("00000000-0000-0000-0000-000000000001")

        self.assertEqual(ctx.exception.status_code, 503)
        self.assertTrue(ctx.exception.retryable)

    def test_execute_async_route_takes_handle_first_then_polls(self) -> None:
        ouro = _FakeOuro(
            [
                _FakeResponse({"data": _route_payload(execution_mode="async")}),
                _FakeResponse(
                    {"data": None, "action": _action("in-progress"), "metadata": {}},
                    status_code=202,
                ),
                _FakeResponse({"data": _action("in-progress")}),
                _FakeResponse({"data": _action("success", response={"ok": True})}),
            ]
        )

        with patch("ouro.resources.routes.time.sleep") as sleep:
            action = Routes(ouro).execute(ROUTE_ID, poll_interval=5.0)

        self.assertEqual(action.status, "success")
        self.assertEqual(
            ouro.client.requests[1]["headers"], {"Prefer": "respond-async"}
        )
        # First check comes quickly rather than a full interval later
        self.assertEqual(sleep.call_args_list[0].args, (0.5,))

    def test_execute_sends_notify_level(self) -> None:
        ouro = _FakeOuro(
            [
                _FakeResponse({"data": _route_payload(execution_mode="async")}),
                _FakeResponse(
                    {"data": None, "action": _action("in-progress"), "metadata": {}},
                    status_code=202,
                ),
            ]
        )

        Routes(ouro).execute(ROUTE_ID, wait=False, notify="none")

        self.assertEqual(
            ouro.client.requests[1]["headers"],
            {"Prefer": "respond-async", "Ouro-Notify": "none"},
        )
        with self.assertRaises(ValueError):
            Routes(ouro).execute(ROUTE_ID, notify="quiet")

    def test_execute_names_the_organization_and_output_team(self) -> None:
        org_id = "00000000-0000-0000-0000-0000000000AA"
        team_id = "00000000-0000-0000-0000-0000000000bb"
        ouro = _FakeOuro(
            [
                _FakeResponse({"data": _route_payload(execution_mode="async")}),
                _FakeResponse(
                    {"data": None, "action": _action("in-progress"), "metadata": {}},
                    status_code=202,
                ),
            ]
        )

        Routes(ouro).execute(ROUTE_ID, wait=False, org_id=org_id, team_id=team_id)

        request = ouro.client.requests[1]
        self.assertEqual(request["headers"]["X-Ouro-Org"], org_id.lower())
        self.assertEqual(request["json"]["config"]["output"], {"team_id": team_id})
        # A pinned client refuses another organization before sending
        self.assertEqual(ouro.checked_org_id, org_id.lower())

    def test_execute_sync_route_waits_inline(self) -> None:
        ouro = _FakeOuro(
            [
                _FakeResponse({"data": _route_payload(execution_mode="sync")}),
                _FakeResponse(
                    {
                        "data": {"responseData": {"ok": True}},
                        "action": _action("success"),
                        "metadata": {},
                    }
                ),
            ]
        )

        action = Routes(ouro).execute(ROUTE_ID)

        self.assertEqual(action.response, {"ok": True})
        self.assertEqual(ouro.client.requests[1]["headers"], {})

    def test_poll_timeout_carries_action_id(self) -> None:
        ouro = _FakeOuro([_FakeResponse({"data": _action("in-progress")})])

        with self.assertRaises(TimeoutError) as ctx:
            Routes(ouro).poll_action(ACTION_ID, timeout=0)

        self.assertEqual(ctx.exception.action_id, ACTION_ID)

    def test_list_my_actions_filters_by_status(self) -> None:
        ouro = _FakeOuro(
            [
                _FakeResponse(
                    {
                        "data": [_action("in-progress", source="mcp")],
                        "pagination": {"hasMore": True},
                    }
                )
            ]
        )

        page = Routes(ouro).list_my_actions(
            status=["queued", "in-progress"], limit=5
        )

        self.assertEqual(page[0].status, "in-progress")
        self.assertTrue(page.has_more)
        self.assertEqual(
            ouro.client.requests[0],
            {
                "path": "/actions",
                "params": {"status": "queued,in-progress", "limit": 5, "offset": 0},
            },
        )

    def test_cancel_action_posts_and_parses_the_result(self) -> None:
        ouro = _FakeOuro(
            [
                _FakeResponse(
                    {
                        "data": {
                            "action_id": ACTION_ID,
                            "status": "cancelling",
                            "signal_delivered": True,
                            "cancel_requested_at": "2026-10-31T12:00:00+00:00",
                        },
                        "error": None,
                    },
                    status_code=202,
                )
            ]
        )

        result = Routes(ouro).cancel_action(ACTION_ID)

        self.assertEqual(ouro.client.requests[0]["path"], f"/actions/{ACTION_ID}/cancel")
        self.assertEqual(result.status, "cancelling")
        self.assertTrue(result.signal_delivered)
        self.assertIsNotNone(result.cancel_requested_at)

    def test_action_cancel_updates_the_action_in_place(self) -> None:
        ouro = _FakeOuro(
            [
                _FakeResponse(
                    {
                        "data": {
                            "action_id": ACTION_ID,
                            "status": "cancelled",
                            "signal_delivered": False,
                            "cancel_requested_at": "2026-10-31T12:00:00+00:00",
                        }
                    }
                )
            ]
        )
        ouro.routes = Routes(ouro)
        action = Action.model_validate(_action("in-progress"), context={"ouro": ouro})

        action.cancel()

        self.assertTrue(action.is_cancelled)
        self.assertTrue(action.is_complete)
        self.assertFalse(action.is_pending)
        self.assertIsNotNone(action.cancel_requested_at)

    def test_cancelling_action_is_still_pending(self) -> None:
        action = Action.model_validate(
            _action("in-progress", cancel_requested_at="2026-10-31T12:00:00+00:00")
        )
        self.assertTrue(action.is_cancelling)
        self.assertFalse(action.is_complete)

    def test_poll_action_returns_cancelled_without_raising(self) -> None:
        ouro = _FakeOuro(
            [
                _FakeResponse(
                    {
                        "data": _action(
                            "in-progress",
                            cancel_requested_at="2026-10-31T12:00:00+00:00",
                        )
                    }
                ),
                _FakeResponse({"data": _action("cancelled")}),
            ]
        )

        with patch("ouro.resources.routes.time.sleep"):
            action = Routes(ouro).poll_action(ACTION_ID, raise_on_error=True)

        self.assertEqual(action.status, "cancelled")

    def test_route_carries_its_cancel_path(self) -> None:
        from ouro.models import Route

        route = Route.model_validate(_route_payload(cancel_path="/cancel"))
        self.assertEqual(route.route.cancel_path, "/cancel")
        self.assertIsNone(Route.model_validate(_route_payload()).route.cancel_path)


class TestActionCli(unittest.TestCase):
    def _run(self, responses: list[_FakeResponse], argv: list[str]):
        ouro = _FakeOuro(responses)
        ouro.routes = Routes(ouro)
        out = io.StringIO()
        with patch("ouro.Ouro", return_value=ouro), redirect_stdout(out), patch(
            "ouro.resources.routes.time.sleep"
        ):
            code = cli.main(argv)
        return code, out.getvalue()

    def test_wait_exits_zero_on_success(self) -> None:
        code, out = self._run(
            [
                _FakeResponse({"data": _action("in-progress")}),
                _FakeResponse(
                    {
                        "data": _action(
                            "success",
                            route={"name": "Relax"},
                            output_assets=[
                                {
                                    "name": "report",
                                    "asset": {"id": "abc", "asset_type": "post"},
                                }
                            ],
                        )
                    }
                ),
            ],
            ["action", "wait", ACTION_ID],
        )

        self.assertEqual(code, 0)
        self.assertIn("success  Relax", out)
        self.assertIn("output: report  post  abc", out)

    def test_wait_exits_one_on_error(self) -> None:
        code, out = self._run(
            [
                _FakeResponse(
                    {
                        "data": _action(
                            "error", response={"error": {"message": "boom"}}
                        )
                    }
                )
            ],
            ["action", "wait", ACTION_ID, "--json"],
        )

        self.assertEqual(code, 1)
        self.assertEqual(json.loads(out)["error"], "boom")

    def test_wait_timeout_exits_124(self) -> None:
        code, out = self._run(
            [
                _FakeResponse({"data": _action("in-progress")}),
                _FakeResponse({"data": _action("in-progress")}),
            ],
            ["action", "wait", ACTION_ID, "--timeout", "0"],
        )

        self.assertEqual(code, 124)
        self.assertIn("in-progress", out)

    def test_wait_exits_three_on_cancelled(self) -> None:
        code, out = self._run(
            [_FakeResponse({"data": _action("cancelled")})],
            ["action", "wait", ACTION_ID, "--json"],
        )

        self.assertEqual(code, 3)
        summary = json.loads(out)
        self.assertEqual(summary["status"], "cancelled")
        self.assertNotIn("error", summary)
        self.assertIn("Cancelled", summary["note"])

    def test_cancel_command_prints_the_result(self) -> None:
        code, out = self._run(
            [
                _FakeResponse(
                    {
                        "data": {
                            "action_id": ACTION_ID,
                            "status": "cancelling",
                            "signal_delivered": True,
                            "cancel_requested_at": "2026-10-31T12:00:00+00:00",
                        }
                    },
                    status_code=202,
                )
            ],
            ["action", "cancel", ACTION_ID, "--json"],
        )

        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out)["status"], "cancelling")

    def test_wait_multiple_all_mode(self) -> None:
        id_b = "00000000-0000-0000-0000-000000000002"
        code, out = self._run(
            [
                _FakeResponse({"data": _action("success", id=ACTION_ID)}),
                _FakeResponse({"data": _action("in-progress", id=id_b)}),
                _FakeResponse({"data": _action("success", id=id_b)}),
            ],
            ["action", "wait", ACTION_ID, id_b, "--json"],
        )

        self.assertEqual(code, 0)
        payload = json.loads(out)
        self.assertEqual([a["action_id"] for a in payload["actions"]], [ACTION_ID, id_b])
        self.assertEqual([a["status"] for a in payload["actions"]], ["success", "success"])

    def test_wait_multiple_any_mode(self) -> None:
        id_b = "00000000-0000-0000-0000-000000000002"
        code, out = self._run(
            [
                _FakeResponse({"data": _action("in-progress", id=ACTION_ID)}),
                _FakeResponse({"data": _action("success", id=id_b)}),
            ],
            ["action", "wait", ACTION_ID, id_b, "--any", "--json"],
        )

        self.assertEqual(code, 0)
        payload = json.loads(out)
        self.assertEqual(
            [(a["action_id"], a["status"]) for a in payload["actions"]],
            [(ACTION_ID, "in-progress"), (id_b, "success")],
        )

    def test_wait_multiple_timeout_exits_124(self) -> None:
        id_b = "00000000-0000-0000-0000-000000000002"
        code, out = self._run(
            [
                _FakeResponse({"data": _action("success", id=ACTION_ID)}),
                _FakeResponse({"data": _action("in-progress", id=id_b)}),
            ],
            ["action", "wait", ACTION_ID, id_b, "--timeout", "0", "--json"],
        )

        self.assertEqual(code, 124)
        payload = json.loads(out)
        self.assertEqual(payload["pending_ids"], [id_b])

    def test_wait_prints_waived_cost(self) -> None:
        code, out = self._run(
            [
                _FakeResponse(
                    {
                        "data": _action(
                            "success",
                            route={"name": "DFT"},
                            metadata={
                                "waived_charge": {
                                    "amount": 20,
                                    "currency": "usd",
                                    "quantity": 321.7,
                                    "cost_unit": "seconds",
                                }
                            },
                        )
                    }
                )
            ],
            ["action", "wait", ACTION_ID],
        )

        self.assertEqual(code, 0)
        self.assertIn("$0.20 (waived)", out)


class TestActionCostAndAssetWebUrl(unittest.TestCase):
    def test_action_cost_billed_usd(self) -> None:
        action = Action.model_validate(
            _action(
                "success",
                started_at="2026-12-01T10:00:00+00:00",
                finished_at="2026-12-01T10:02:30+00:00",
                usage_record={
                    "total_cents": 45,
                    "unit_cost_cents": 1,
                    "quantity": 45,
                    "cost_unit": "seconds",
                    "status": "confirmed",
                },
            )
        )
        self.assertEqual(action.duration_seconds, 150.0)
        self.assertEqual(action.cost_usd, 0.45)
        self.assertEqual(action.cost["total_cents"], 45)
        self.assertFalse(action.cost["waived"])

    def test_action_cost_waived_usd(self) -> None:
        action = Action.model_validate(
            _action(
                "success",
                metadata={
                    "waived_charge": {
                        "amount": 20,
                        "currency": "usd",
                        "quantity": 321.731,
                        "cost_unit": "seconds",
                        "runtime": {"billed_seconds": 321.731},
                    }
                },
            )
        )
        self.assertEqual(action.cost_usd, 0.2)
        self.assertTrue(action.cost["waived"])
        self.assertEqual(action.cost["total_cents"], 20)
        self.assertEqual(action.cost["runtime"]["billed_seconds"], 321.731)

    def test_action_cost_btc_and_free(self) -> None:
        btc_action = Action.model_validate(
            _action(
                "success",
                btc_charges=[{"type": "route_usage", "value": -150, "status": "confirmed"}],
            )
        )
        self.assertIsNone(btc_action.cost_usd)
        self.assertEqual(btc_action.cost["sats"], 150)
        self.assertEqual(btc_action.cost["direction"], "charged")
        self.assertFalse(btc_action.cost["waived"])

        free_action = Action.model_validate(_action("success"))
        self.assertIsNone(free_action.cost)
        self.assertIsNone(free_action.cost_usd)
        self.assertIsNone(free_action.duration_seconds)

    def test_wait_actions_skips_completed_and_raises_on_error(self) -> None:
        id_b = "00000000-0000-0000-0000-000000000002"
        ouro = _FakeOuro(
            [
                _FakeResponse({"data": _action("success", id=ACTION_ID)}),
                _FakeResponse({"data": _action("in-progress", id=id_b)}),
                _FakeResponse({"data": _action("success", id=id_b)}),
            ]
        )
        with patch("ouro.resources.routes.time.sleep"):
            actions = Routes(ouro).wait_actions([ACTION_ID, id_b])
        self.assertEqual([str(a.id) for a in actions], [ACTION_ID, id_b])
        # ACTION_ID was polled once; id_b was polled twice
        self.assertEqual(
            [req["path"] for req in ouro.client.requests],
            [f"/actions/{ACTION_ID}", f"/actions/{id_b}", f"/actions/{id_b}"],
        )

        err_ouro = _FakeOuro(
            [
                _FakeResponse(
                    {
                        "data": _action(
                            "error",
                            id=ACTION_ID,
                            response={"error": {"message": "upstream failed"}},
                        )
                    }
                )
            ]
        )
        with self.assertRaises(RouteExecutionError):
            Routes(err_ouro).wait_actions([ACTION_ID], raise_on_error=True)

    def test_asset_web_url_normalizes_slug_and_url(self) -> None:
        from ouro.models.asset import Asset, AssetRef

        base = {
            "id": ACTION_ID,
            "user_id": ACTION_ID,
            "org_id": ACTION_ID,
            "team_id": ACTION_ID,
            "visibility": "public",
            "asset_type": "post",
            "created_at": "2026-01-01T00:00:00+00:00",
            "last_updated": "2026-01-01T00:00:00+00:00",
        }
        with_url = Asset.model_validate(
            {**base, "slug": "/posts/alice/hi", "url": "https://ouro.foundation/posts/alice/hi"}
        )
        self.assertEqual(with_url.web_url, "https://ouro.foundation/posts/alice/hi")

        slug_leading = Asset.model_validate({**base, "slug": "/posts/alice/hi"})
        self.assertEqual(slug_leading.web_url, "https://ouro.foundation/posts/alice/hi")

        slug_bare = AssetRef.model_validate({"id": ACTION_ID, "slug": "posts/alice/hi"})
        self.assertEqual(slug_bare.web_url, "https://ouro.foundation/posts/alice/hi")

        empty = AssetRef.model_validate({"id": ACTION_ID})
        self.assertIsNone(empty.web_url)


if __name__ == "__main__":
    unittest.main()
