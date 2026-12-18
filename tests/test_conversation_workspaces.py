import json
from types import SimpleNamespace

import httpx

from ouro.resources.conversations import Conversations


def test_publish_select_and_read_outside_messages():
    calls = []

    def handle(request):
        calls.append(request)
        assert request.url.path == "/conversations/room/workspaces"
        return httpx.Response(
            200,
            json={
                "data": [{"position": 2}]
                if request.method == "GET"
                else {"position": 1}
            },
        )

    with httpx.Client(
        base_url="https://ouro.test", transport=httpx.MockTransport(handle)
    ) as client:
        chats = Conversations(SimpleNamespace(client=client, websocket=None))
        snapshot = {"version": 1, "title": "Measurements"}
        assert chats.publish_workspace("room", snapshot)["position"] == 1
        chats.share_selection("room", "revision", [1, 3])
        assert json.loads(calls[0].content) == snapshot
        assert json.loads(calls[1].content) == {
            "version": 1,
            "source": "result",
            "id": "revision",
            "rows": [1, 3],
        }
        assert chats.workspace_events("room", kind="selection", after=0) == [
            {"position": 2}
        ]
        assert dict(calls[2].url.params) == {"kind": "selection", "after": "0"}
