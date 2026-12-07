from concurrent.futures import ThreadPoolExecutor
from datetime import date
import sqlite3

from fastapi.testclient import TestClient
import pytest

from agentflow.api import create_app
from agentflow.model import AnswerQuote, IntentDecision


HEADERS = {"Authorization": "Bearer fixture-alice"}
BOB = {"Authorization": "Bearer fixture-bob"}
STAFF = {"Authorization": "Bearer fixture-staff"}
OTHER_STAFF = {"Authorization": "Bearer fixture-other-staff"}
RETURN = "耳机右边没有声音，订单号20261206001，我想退货。"


def app(data_dir, model=None):
    return create_app(data_dir, {"fixture-alice": "alice", "fixture-bob": "bob",
                                 "fixture-staff": "staff:mei", "fixture-other-staff": "staff:chen"},
                      date(2026, 12, 6), model)


def submit(client, message=RETURN, headers=HEADERS):
    response = client.post("/returns", json={"message": message}, headers=headers)
    assert response.status_code == 200
    return response.json()


def confirm(client, run_id, approve, headers=HEADERS):
    return client.post(f"/returns/{run_id}/confirm", json={"approve": approve}, headers=headers)


def details(client, run_id, text, headers=HEADERS):
    return client.post(f"/returns/{run_id}/details", json={"message": text}, headers=headers)


def ticket_count(data_dir):
    with sqlite3.connect(data_dir / "business.db") as conn:
        return conn.execute("SELECT COUNT(*) FROM tickets").fetchone()[0]


def test_confirmation_survives_restart_and_write_is_idempotent(tmp_path):
    with TestClient(app(tmp_path)) as client:
        pending = submit(client)
        assert pending["status"] == "awaiting_confirmation"
        assert pending["policy"]["id"] == "demo-return-v1"
        assert ticket_count(tmp_path) == 0

    with TestClient(app(tmp_path)) as client:
        run_id = pending["run_id"]
        assert confirm(client, run_id, True, BOB).status_code == 404
        result = confirm(client, run_id, True).json()
        assert result["status"] == "ticket_created"
        assert confirm(client, run_id, True).json()["case_id"] == result["case_id"]
        another = submit(client)
        assert confirm(client, another["run_id"], True).json()["case_id"] == result["case_id"]
        assert [event["next_action"] for event in result["trace"] if event["step"] == "supervisor"] == [
            "route", "lookup_order", "find_policy", "verify_eligibility", "confirm", "create_ticket", "finish"
        ]
        assert ticket_count(tmp_path) == 1


@pytest.mark.parametrize(("text", "status"), [
    ("耳机坏了，我要退货。", "clarification"),
    ("帮我修改购物地址。", "human"),
    ("商品坏了，订单20261206002，我要退货。", "ineligible"),
    ("商品损坏，订单20261206003，请退货。", "order_unavailable"),
])
def test_terminal_paths_do_not_create_tickets(tmp_path, text, status):
    with TestClient(app(tmp_path)) as client:
        pending = submit(client, text)
        assert pending["status"] == status
        assert confirm(client, pending["run_id"], True).json()["status"] == status
        assert ticket_count(tmp_path) == 0


def test_cancel_and_authentication(tmp_path):
    with TestClient(app(tmp_path)) as client:
        assert client.post("/returns", json={"message": RETURN}).status_code == 401
        pending = submit(client)
        assert confirm(client, pending["run_id"], "true").status_code == 422
        assert confirm(client, pending["run_id"], False).json()["status"] == "cancelled"
        assert ticket_count(tmp_path) == 0


def test_resume_missing_details_after_restart(tmp_path):
    with TestClient(app(tmp_path)) as client:
        initial = submit(client, "订单号20261206001，我想退货。")
        run_id = initial["run_id"]
        assert initial["status"] == "clarification"
        assert "具体问题" in initial["reply"]

    with TestClient(app(tmp_path)) as client:
        assert details(client, run_id, "右边没有声音", BOB).status_code == 404
        assert confirm(client, run_id, True).json()["status"] == "clarification"
        pending = details(client, run_id, "右边没有声音").json()
        assert pending["status"] == "awaiting_confirmation"
        assert pending["run_id"] == run_id
        assert ticket_count(tmp_path) == 0
        assert confirm(client, run_id, True).json()["status"] == "ticket_created"


def test_stops_after_bounded_clarification(tmp_path):
    with TestClient(app(tmp_path)) as client:
        run_id = submit(client, "我要退货。")["run_id"]
        for _ in range(3):
            response = details(client, run_id, "还是没有订单号").json()
        assert response["status"] == "human"
        assert response["trace"][-1]["handoff_reason"] == "step_budget_exhausted"
        assert ticket_count(tmp_path) == 0


class ModelFixture:
    def classify(self, message):
        if message == "怎么查询发票？":
            raise TimeoutError()
        return IntentDecision(intent="policy_question")

    def select_quote(self, message, policy):
        return AnswerQuote(source_id=policy.id, quote="无来源的发票办理承诺")


def test_model_routing_and_grounded_fallback(tmp_path):
    with TestClient(app(tmp_path, ModelFixture())) as client:
        answer = submit(client, "电子发票规则是什么？")
        assert answer["status"] == "answered"
        assert answer["citations"][0]["id"] == "demo-invoice-v1"
        assert "订单完成后" in answer["reply"]
        assert "无来源" not in answer["reply"]
        assert {"model", "extractive_fallback"} <= {e.get("route_source") for e in answer["trace"]}
        fallback = submit(client, "怎么查询发票？")
        assert "rules_fallback" in {e.get("route_source") for e in fallback["trace"]}


def test_no_evidence_enters_staff_queue_and_is_claimed_once(tmp_path):
    with TestClient(app(tmp_path, ModelFixture())) as client:
        entry = submit(client, "是否提供礼品包装？")
        assert entry["status"] == "human"
        assert entry["trace"][-1]["handoff_reason"] == "missing_policy_evidence"
        assert client.get("/staff/handoffs", headers=HEADERS).status_code == 403
        queue_id = entry["queue_id"]
        assert client.get("/staff/handoffs", headers=STAFF).json()[0]["id"] == queue_id
        path = f"/staff/handoffs/{queue_id}"
        assert client.post(path + "/claim", headers=STAFF).json()["status"] == "claimed"
        assert client.post(path + "/claim", headers=OTHER_STAFF).status_code == 409
        assert client.post(path + "/resolve", headers=STAFF,
                           json={"message": "已告知客户需要核实。"}).json()["status"] == "resolved"
        assert client.get("/staff/handoffs", headers=STAFF).json() == []


def test_concurrent_confirmations_share_one_ticket(tmp_path):
    with TestClient(app(tmp_path)) as client:
        pending = [submit(client) for _ in range(32)]
        assert all(run["status"] == "awaiting_confirmation" for run in pending)
        assert ticket_count(tmp_path) == 0

        with ThreadPoolExecutor(max_workers=8) as pool:
            responses = list(pool.map(lambda run: confirm(client, run["run_id"], True), pending))

        assert all(response.status_code == 200 for response in responses)
        results = [response.json() for response in responses]
        assert all(result["status"] == "ticket_created" for result in results)
        assert len({result["case_id"] for result in results}) == 1
        assert ticket_count(tmp_path) == 1
