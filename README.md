# 售后通 · 电商售后与工单自动化

用模拟订单演示从售后请求到退货工单的流程。参考
[AgentDesk 的业务流程](https://agent-desk.huabei.pro/docs/architecture/)与
[LangGraph 的 Interrupt/Resume 机制](https://docs.langchain.com/oss/python/langgraph/interrupts)。

## 业务流程

识别退货请求 → 按已认证身份查订单 → 读取店铺政策 → 检查签收期限 → 暂停等待确认 → 幂等创建工单。

工作流使用 Supervisor、共享状态和会话持久化来处理多轮售后请求。

- 订单查询、政策查找、资格检查和工单执行结束后回到 Supervisor。Supervisor 根据当前状态生成结构化路由决定，由 LangGraph 调度下一步。
- 缺少订单号或商品问题时暂停，可在同一流程补充信息，已填信息随断点保留。补充次数和调度步数均有上限，超限提示联系人工客服。
- 审批节点和补充信息节点分别恢复。提供补充信息无法推进待审批的流程，明确确认后才能创建工单。

入口支持 OpenAI 兼容模型的结构化意图分类。模型超时或输出超出枚举时回退到规则，
Supervisor 仍负责检查订单归属、资格和确认。政策节点从退货、物流、发票三条版本化资料
中做关键词召回，带来源回复。模型只能选择可核验的原文，证据不足时进入人工队列。
工单和队列只写入本地 SQLite。

## 本机运行

在仓库根目录运行。

```powershell
python -m pip install -r requirements.txt
$token = python -c "import secrets; print(secrets.token_urlsafe(32))"
$staffToken = python -c "import secrets; print(secrets.token_urlsafe(32))"
$env:AGENTFLOW_DEMO_TOKENS = ConvertTo-Json -Compress -InputObject @{$token = 'alice'; $staffToken = 'staff:mei'}
python -m uvicorn --factory agentflow.api:from_env --host 127.0.0.1 --port 8073
```

通过 `/docs` 的 Authorize 填入令牌，然后调用 `POST /returns`：

```json
{"message": "耳机右边没有声音，订单号20261206001，我想退货。"}
```

如果返回 `clarification`，向 `POST /returns/{run_id}/details` 提交
`{"message": "耳机右边没有声音"}` 补充信息。返回 `awaiting_confirmation` 后，
向 `POST /returns/{run_id}/confirm` 提交 `{"approve": true}`。
设置 `AGENTFLOW_DATA` 可选择持久化目录。样例订单在数据库首次创建时按当天初始化。

询问「怎么申请电子发票」可验证政策问答。询问资料未覆盖的内容可验证转人工。
用客服令牌访问 `GET /staff/handoffs`，再用 `POST /staff/handoffs/{queue_id}/claim`
领取，最后向 `POST /staff/handoffs/{queue_id}/resolve` 提交 `{"message":"处理记录"}`。

在启动服务前配置 `AGENTFLOW_MODEL_API_KEY`、`AGENTFLOW_MODEL_BASE_URL` 和
`AGENTFLOW_MODEL_NAME` 可启用模型。模型收到当前测试消息，连续数字和电子邮箱会被替换。
联调请使用模拟请求。

## 本轮工程验证

- Eval — 使用模拟订单验证申请、确认、超期、权限隔离、模型异常降级、政策引用和客服领取。运行 `python -m pytest -q`。
- Trace — API 返回流程节点、处理结果及耗时，Supervisor 事件还包含下一动作和路由原因。
- Deploy — 支持 FastAPI 单实例本地启动，工单和中断点保存在两个 SQLite 文件中。
- Security — 请求账户由服务器令牌配置确定，按账户限定订单查询和工作流恢复。工单节点在确认后运行，数据库唯一约束处理重复提交。演示令牌用于本机试用。

当前为本地模拟版，政策召回覆盖这三条资料，人工流程通过 API 操作。
