"""Small, versioned store-policy corpus and extractive retrieval."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Policy:
    id: str
    title: str
    text: str
    terms: tuple[str, ...]

    def citation(self) -> dict:
        return {"id": self.id, "title": self.title}


RETURN_POLICY = Policy(
    "demo-return-v1", "模拟店铺退货政策",
    "商品签收后 7 天内，报告质量问题可申请退货工单。",
    ("退货", "退款", "售后期限", "签收期限", "return", "refund"),
)
POLICIES = (
    RETURN_POLICY,
    Policy("demo-logistics-v1", "模拟店铺物流说明",
           "发货后可在订单详情中查看快递公司和运单号。",
           ("物流", "发货", "运单", "快递", "shipping", "tracking")),
    Policy("demo-invoice-v1", "模拟店铺发票说明",
           "订单完成后，可在订单详情的发票入口申请电子发票。",
           ("发票", "开票", "invoice")),
)


def retrieve_policy(query: str) -> Policy | None:
    text = query.casefold()
    matches = [(sum(term in text for term in policy.terms), policy) for policy in POLICIES]
    matches.sort(key=lambda pair: pair[0], reverse=True)
    score, policy = matches[0]
    return policy if score > matches[1][0] else None
