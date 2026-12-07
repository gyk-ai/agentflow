"""Stateful return-request workflow for the AgentFlow demo store."""

from contextlib import closing
from datetime import date, timedelta
from pathlib import Path
import re
import sqlite3
from threading import Lock
from time import perf_counter
from typing import Literal, TypedDict
from uuid import uuid4

from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from pydantic import BaseModel

from .knowledge import RETURN_POLICY, retrieve_policy
from .model import IntentDecision, SupportModel

POLICY = {
    "id": RETURN_POLICY.id,
    "window_days": 7,
    "summary": RETURN_POLICY.text,
}
ORDER_NUMBER = re.compile(r"(?<!\d)\d{8,20}(?!\d)")
RETURN_TERMS = ("退货", "退款", "return", "refund")
ISSUE_TERMS = ("坏", "损", "故障", "没声音", "没有声音", "质量", "defective", "broken")
MAX_CLARIFICATIONS = 3
MAX_DISPATCHES = 16

Action = Literal["route", "collect_details", "lookup_order", "find_policy",
                 "verify_eligibility", "answer_policy", "confirm", "create_ticket", "enqueue_handoff", "finish"]


class RouteDecision(BaseModel):
    next_action: Action
    reason: str


class State(TypedDict, total=False):
    account: str
    message: str
    order_id: str
    status: str
    reply: str
    signed_on: str
    policy: dict
    case_id: str
    trace: list[dict]
    next_action: Action
    dispatches: int
    clarification_rounds: int
    return_requested: bool
    issue_reported: bool
    run_id: str
    route_source: str
    citations: list[dict]
    queue_id: str
    handoff_reason: str


class Store:
    def __init__(self, path: Path, today: date):
        self.path = path
        with closing(sqlite3.connect(path)) as conn, conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS orders (
                    id TEXT PRIMARY KEY, account TEXT NOT NULL, signed_on TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS tickets (
                    id TEXT PRIMARY KEY, account TEXT NOT NULL, order_id TEXT NOT NULL,
                    UNIQUE(account, order_id)
                );
                CREATE TABLE IF NOT EXISTS handoffs (
                    id TEXT PRIMARY KEY, run_id TEXT NOT NULL UNIQUE, account TEXT NOT NULL,
                    message TEXT NOT NULL, reason TEXT NOT NULL, status TEXT NOT NULL,
                    assignee TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP
                );
            """)
            columns = {row[1] for row in conn.execute("PRAGMA table_info(handoffs)")}
            if "resolution" not in columns:
                conn.execute("ALTER TABLE handoffs ADD COLUMN resolution TEXT")
            conn.executemany("INSERT OR IGNORE INTO orders VALUES (?, ?, ?)", [
                ("20261206001", "alice", (today - timedelta(days=1)).isoformat()),
                ("20261206002", "alice", (today - timedelta(days=10)).isoformat()),
                ("20261206003", "bob", (today - timedelta(days=1)).isoformat()),
            ])

    def order(self, account: str, order_id: str) -> str | None:
        with closing(sqlite3.connect(self.path)) as conn:
            row = conn.execute("SELECT signed_on FROM orders WHERE account=? AND id=?",
                               (account, order_id)).fetchone()
            return row[0] if row else None

    def ticket(self, account: str, order_id: str) -> str:
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute(
                "INSERT INTO tickets VALUES (?, ?, ?) ON CONFLICT(account, order_id) DO NOTHING",
                (uuid4().hex[:16], account, order_id),
            )
            return conn.execute("SELECT id FROM tickets WHERE account=? AND order_id=?",
                                (account, order_id)).fetchone()[0]

    def enqueue(self, run_id: str, account: str, message: str, reason: str) -> str:
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute(
                "INSERT INTO handoffs (id,run_id,account,message,reason,status)"
                " VALUES (?,?,?,?,?,'pending') ON CONFLICT(run_id) DO NOTHING",
                (uuid4().hex, run_id, account, message, reason),
            )
            return conn.execute("SELECT id FROM handoffs WHERE run_id=?", (run_id,)).fetchone()[0]

    def queue(self, staff: str) -> list[dict]:
        with closing(sqlite3.connect(self.path)) as conn:
            conn.row_factory = sqlite3.Row
            return [dict(row) for row in conn.execute(
                "SELECT * FROM handoffs WHERE status='pending' OR (status='claimed' AND assignee=?)"
                " ORDER BY created_at,id", (staff,)
            )]

    def claim(self, queue_id: str, staff: str) -> dict | None:
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.row_factory = sqlite3.Row
            conn.execute(
                "UPDATE handoffs SET status='claimed',assignee=? WHERE id=? AND status='pending'",
                (staff, queue_id),
            )
            row = conn.execute("SELECT * FROM handoffs WHERE id=? AND assignee=?", (queue_id, staff)).fetchone()
            return dict(row) if row else None

    def resolve(self, queue_id: str, staff: str, note: str) -> bool:
        with closing(sqlite3.connect(self.path)) as conn, conn:
            changed = conn.execute(
                "UPDATE handoffs SET status='resolved', resolution=?"
                " WHERE id=? AND status='claimed' AND assignee=?",
                (note, queue_id, staff),
            )
            return changed.rowcount == 1


def result(state: State, step: str, start: float, decision: RouteDecision | None = None,
           **fields) -> dict:
    event = {
        "step": step,
        "outcome": fields.get("status", "continue"),
        "elapsed_ms": round((perf_counter() - start) * 1000, 2),
    }
    if decision is not None:
        event.update(decision.model_dump())
    for key in ("route_source", "handoff_reason", "evidence_id"):
        if key in fields:
            event[key] = fields[key]
    return {**fields, "trace": [*state.get("trace", []), event]}


class ReturnWorkflow:
    def __init__(self, directory: Path, today: date | None = None, model: SupportModel | None = None):
        directory.mkdir(parents=True, exist_ok=True)
        self.today = today
        self.model = model
        self.store = Store(directory / "business.db", self.current_date())
        self.lock = Lock()
        self.connection = sqlite3.connect(directory / "checkpoints.db", check_same_thread=False)
        graph = StateGraph(State)
        workers = {
            "route": self.route,
            "collect_details": self.collect_details,
            "lookup_order": self.lookup_order,
            "find_policy": self.find_policy,
            "verify_eligibility": self.verify_eligibility,
            "answer_policy": self.answer_policy,
            "confirm": self.confirm,
            "create_ticket": self.create_ticket,
        }
        graph.add_node("supervisor", self.supervise)
        graph.add_edge(START, "supervisor")
        for name, worker in workers.items():
            graph.add_node(name, worker)
            graph.add_edge(name, "supervisor")
        graph.add_node("enqueue_handoff", self.enqueue_handoff)
        graph.add_edge("enqueue_handoff", END)
        graph.add_conditional_edges("supervisor", lambda s: s["next_action"],
                                    {**{name: name for name in workers}, "enqueue_handoff": "enqueue_handoff",
                                     "finish": END})
        self.graph = graph.compile(checkpointer=SqliteSaver(self.connection))

    def current_date(self) -> date:
        return self.today or date.today()

    @staticmethod
    def supervise(state: State) -> dict:
        start = perf_counter()
        status = state.get("status")
        count = state.get("dispatches", 0)
        if status == "human":
            decision = RouteDecision(next_action="enqueue_handoff", reason="human_review_required")
            return result(state, "supervisor", start, decision, next_action=decision.next_action)
        if status in ("ticket_created", "answered", "order_unavailable", "ineligible", "cancelled"):
            decision = RouteDecision(next_action="finish", reason="terminal_status")
            return result(state, "supervisor", start, decision, next_action=decision.next_action)
        attempts_exhausted = (status == "clarification"
                              and state.get("clarification_rounds", 0) >= MAX_CLARIFICATIONS)
        if count >= MAX_DISPATCHES or attempts_exhausted:
            decision = RouteDecision(next_action="enqueue_handoff", reason="step_budget_exhausted")
            return result(state, "supervisor", start, decision, next_action=decision.next_action,
                          status="human", handoff_reason="step_budget_exhausted",
                          reply="暂时无法核实退货所需信息。")

        if status == "approved":
            decision = RouteDecision(next_action="create_ticket", reason="customer_approved")
        elif status == "awaiting_confirmation":
            decision = RouteDecision(next_action="confirm", reason="approval_required")
        elif status == "clarification":
            decision = RouteDecision(next_action="collect_details", reason="missing_return_details")
        elif status == "policy_question":
            decision = RouteDecision(next_action="answer_policy", reason="policy_question")
        elif not state.get("order_id") or not state.get("issue_reported"):
            decision = RouteDecision(next_action="route", reason="interpret_request")
        elif "signed_on" not in state:
            decision = RouteDecision(next_action="lookup_order", reason="order_ownership_not_checked")
        elif "policy" not in state:
            decision = RouteDecision(next_action="find_policy", reason="policy_not_loaded")
        else:
            decision = RouteDecision(next_action="verify_eligibility", reason="order_and_policy_ready")
        return result(state, "supervisor", start, decision, next_action=decision.next_action,
                      dispatches=count + 1)

    def route(self, state: State) -> dict:
        start = perf_counter()
        text = state["message"].casefold()
        intent, source = self.classify(state, text)
        if intent == "human":
            return result(state, "route", start, status="human", route_source=source,
                          handoff_reason="unsupported_request")
        if intent == "policy_question":
            return result(state, "route", start, status="policy_question", route_source=source)
        order_ids = set(ORDER_NUMBER.findall(text))
        order = state.get("order_id", "")
        if order_ids:
            order = order_ids.pop() if len(order_ids) == 1 else ""
        issue = bool(state.get("issue_reported") or any(term in text for term in ISSUE_TERMS))
        fields = {"return_requested": True, "order_id": order, "issue_reported": issue, "route_source": source}
        if not order or not issue:
            ask = "请提供要处理的一个订单号。" if issue else "请描述商品出现的具体问题。"
            if not order and not issue:
                ask = "请提供一个订单号和具体的商品问题。"
            return result(state, "route", start, status="clarification", reply=ask, **fields)
        return result(state, "route", start, status="running", **fields)

    def classify(self, state: State, text: str) -> tuple[str, str]:
        if state.get("return_requested"):
            return "return_request", "checkpoint"
        source = "rules"
        if self.model is not None:
            try:
                decision = IntentDecision.model_validate(self.model.classify(state["message"]))
                return decision.intent, "model"
            except Exception:
                source = "rules_fallback"
        wants_return = any(term in text for term in RETURN_TERMS)
        action_cue = any(term in text for term in ("我要", "我想", "帮我", "申请", *ISSUE_TERMS))
        if wants_return and (action_cue or ORDER_NUMBER.search(text)):
            return "return_request", source
        return ("policy_question" if retrieve_policy(text) else "human"), source

    def answer_policy(self, state: State) -> dict:
        start = perf_counter()
        policy = retrieve_policy(state["message"])
        if policy is None:
            return result(state, "answer_policy", start, status="human", handoff_reason="missing_policy_evidence")
        source = "extractive"
        if self.model is not None:
            try:
                quote = self.model.select_quote(state["message"], policy)
                if quote.source_id == policy.id and quote.quote.strip() == policy.text:
                    source = "model_verified"
                else:
                    source = "extractive_fallback"
            except Exception:
                source = "extractive_fallback"
        return result(state, "answer_policy", start, status="answered", reply=policy.text,
                      citations=[policy.citation()], evidence_id=policy.id, route_source=source)

    def enqueue_handoff(self, state: State) -> dict:
        start = perf_counter()
        reason = state.get("handoff_reason", "human_review_required")
        item = self.store.enqueue(state["run_id"], state["account"], state["message"], reason)
        return result(state, "enqueue_handoff", start, status="human", queue_id=item,
                      handoff_reason=reason, reply="已转人工客服，等待领取。")

    @staticmethod
    def collect_details(state: State) -> dict:
        message = interrupt({"kind": "clarification", "prompt": state["reply"]})
        start = perf_counter()
        return result(state, "collect_details", start, status="running", message=message,
                      clarification_rounds=state.get("clarification_rounds", 0) + 1)

    def lookup_order(self, state: State) -> dict:
        start = perf_counter()
        signed_on = self.store.order(state["account"], state["order_id"])
        if signed_on is None:
            return result(state, "lookup_order", start, status="order_unavailable",
                          reply="无法查询该订单，请核对订单号。")
        return result(state, "lookup_order", start, signed_on=signed_on)

    def find_policy(self, state: State) -> dict:
        start = perf_counter()
        return result(state, "find_policy", start, policy=POLICY.copy())

    def _eligible(self, state: State) -> bool:
        elapsed = self.current_date() - date.fromisoformat(state["signed_on"])
        return 0 <= elapsed.days <= state["policy"]["window_days"]

    def verify_eligibility(self, state: State) -> dict:
        start = perf_counter()
        if not self._eligible(state):
            return result(state, "verify_eligibility", start, status="ineligible",
                          reply="该订单不在演示店铺的申请期限内。")
        return result(state, "verify_eligibility", start, status="awaiting_confirmation",
                      reply="符合演示店铺的申请条件。请确认是否为该订单创建退货工单。")

    def confirm(self, state: State) -> dict:
        approved = interrupt({"order_id": state["order_id"], "policy_id": state["policy"]["id"]})
        start = perf_counter()
        if approved is not True:
            return result(state, "confirm", start, status="cancelled", reply="已取消，本次未创建工单。")
        if not self._eligible(state):
            return result(state, "confirm", start, status="ineligible", reply="确认时已超过申请期限。")
        return result(state, "confirm", start, status="approved")

    def create_ticket(self, state: State) -> dict:
        start = perf_counter()
        ticket = self.store.ticket(state["account"], state["order_id"])
        return result(state, "create_ticket", start, status="ticket_created", case_id=ticket,
                      reply=f"演示退货工单 {ticket} 已登记，等待客服处理。")

    def start(self, account: str, message: str) -> dict:
        run_id = str(uuid4())
        config = self.config(account, run_id)
        with self.lock:
            self.graph.invoke({"run_id": run_id, "account": account, "message": message, "trace": []}, config)
            return self.view(run_id, self.graph.get_state(config).values)

    def resume(self, account: str, run_id: str, response: bool | str) -> dict | None:
        config = self.config(account, run_id)
        expected_step = "confirm" if isinstance(response, bool) else "collect_details"
        with self.lock:
            snapshot = self.graph.get_state(config)
            if not snapshot.values:
                return None
            if snapshot.next == (expected_step,):
                self.graph.invoke(Command(resume=response, update={"run_id": run_id}), config)
                snapshot = self.graph.get_state(config)
            return self.view(run_id, snapshot.values)

    @staticmethod
    def config(account: str, run_id: str) -> dict:
        return {"configurable": {"thread_id": f"{account}:{run_id}"}, "recursion_limit": 40}

    @staticmethod
    def view(run_id: str, state: State) -> dict:
        fields = ("status", "reply", "case_id", "policy", "trace", "citations", "queue_id")
        return {"run_id": run_id, **{field: state[field] for field in fields if field in state}}

    def close(self) -> None:
        self.connection.close()
