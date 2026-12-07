"""Local FastAPI entry point for the AgentFlow project."""

from contextlib import asynccontextmanager
from datetime import date
import hmac
import json
import os
from pathlib import Path

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field, StrictBool, UUID4

from .model import SupportModel
from .workflow import ReturnWorkflow


class RequestInput(BaseModel):
    message: str = Field(min_length=1, max_length=1500)


class ConfirmationInput(BaseModel):
    approve: StrictBool


def create_app(data_dir: Path, tokens: dict[str, str], today: date | None = None,
               model: SupportModel | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.workflow = ReturnWorkflow(data_dir, today, model)
        try:
            yield
        finally:
            app.state.workflow.close()

    app = FastAPI(title="AgentFlow 电商售后工单", lifespan=lifespan)
    bearer = HTTPBearer(auto_error=False)

    def account(auth: HTTPAuthorizationCredentials | None = Depends(bearer)) -> str:
        if auth:
            supplied = auth.credentials.encode("utf-8")
            for token, account_id in tokens.items():
                if hmac.compare_digest(token.encode("utf-8"), supplied):
                    return account_id
        raise HTTPException(401, "请提供有效的访问凭据。", headers={"WWW-Authenticate": "Bearer"})

    def customer(account_id: str = Depends(account)) -> str:
        if account_id.startswith("staff:"):
            raise HTTPException(403, "请使用客户账户。")
        return account_id

    def staff(account_id: str = Depends(account)) -> str:
        if not account_id.startswith("staff:"):
            raise HTTPException(403, "仅客服人员可以访问队列。")
        return account_id

    @app.get("/health")
    def health():
        return {"status": "ready"}

    @app.post("/returns")
    def start(payload: RequestInput, request: Request, account_id: str = Depends(customer)):
        return request.app.state.workflow.start(account_id, payload.message)

    @app.post("/returns/{run_id}/confirm")
    def confirm(run_id: UUID4, payload: ConfirmationInput, request: Request,
                account_id: str = Depends(customer)):
        result = request.app.state.workflow.resume(account_id, str(run_id), payload.approve)
        if result is None:
            raise HTTPException(404, "未找到该售后请求。")
        return result

    @app.post("/returns/{run_id}/details")
    def add_details(run_id: UUID4, payload: RequestInput, request: Request,
                    account_id: str = Depends(customer)):
        result = request.app.state.workflow.resume(account_id, str(run_id), payload.message)
        if result is None:
            raise HTTPException(404, "未找到该售后请求。")
        return result

    @app.get("/staff/handoffs")
    def pending_handoffs(request: Request, account_id: str = Depends(staff)):
        return request.app.state.workflow.store.queue(account_id)

    @app.post("/staff/handoffs/{queue_id}/claim")
    def claim_handoff(queue_id: str, request: Request, account_id: str = Depends(staff)):
        item = request.app.state.workflow.store.claim(queue_id, account_id)
        if item is None:
            raise HTTPException(409, "该请求不存在或已被其他客服领取。")
        return item

    @app.post("/staff/handoffs/{queue_id}/resolve")
    def resolve_handoff(queue_id: str, payload: RequestInput, request: Request,
                        account_id: str = Depends(staff)):
        if not request.app.state.workflow.store.resolve(queue_id, account_id, payload.message):
            raise HTTPException(409, "该请求尚未由当前客服领取或已结案。")
        return {"status": "resolved"}

    return app


def from_env() -> FastAPI:
    tokens = json.loads(os.environ.get("AGENTFLOW_DEMO_TOKENS", "{}"))
    if not isinstance(tokens, dict) or not tokens or any(
        len(token) < 24 or not isinstance(account, str)
        or (account not in ("alice", "bob") and not (account.startswith("staff:") and len(account) > 6))
        for token, account in tokens.items()
    ):
        raise ValueError("配置 AGENTFLOW_DEMO_TOKENS，映射到 alice、bob 或 staff:姓名。")
    key = os.environ.get("AGENTFLOW_MODEL_API_KEY")
    model = None
    if key:
        model = SupportModel(key, os.environ["AGENTFLOW_MODEL_BASE_URL"], os.environ["AGENTFLOW_MODEL_NAME"])
    return create_app(Path(os.environ.get("AGENTFLOW_DATA", "./data")), tokens, model=model)
