"""消息队列的**统一抽象** ✓。

语义基准：家族规范 `gboot-core/docs/MQ-BEHAVIOR.md`（Q01~Q20 ✓）。
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

#: **统一错误码集合** ✓（Q17 ✓ —— 跨语言完全同名 ✓）。
CODES = (
    "OK",
    "INVALID_PARAM",
    "INVALID_TOPIC",
    "INVALID_MESSAGE_TYPE",
    "SERIALIZE_FAILED",
    "DELIVERY_FAILED",
    "QUOTA_EXCEEDED",
    "UNAVAILABLE",
    "INTERNAL",
)

CODE_OK = "OK"
CODE_INVALID_PARAM = "INVALID_PARAM"
CODE_INVALID_TOPIC = "INVALID_TOPIC"
CODE_INVALID_MESSAGE_TYPE = "INVALID_MESSAGE_TYPE"
CODE_DELIVERY_FAILED = "DELIVERY_FAILED"
CODE_QUOTA_EXCEEDED = "QUOTA_EXCEEDED"

#: 迅速消息 ✓（Q02 ✓）。
TYPE_RAPID = "0"
#: 确认消息 ✓（Q02 ✓）。
TYPE_CONFIRM = "1"
#: 可靠性消息 ✓（Q02 ✓）。
TYPE_RELIANT = "2"

#: 最长延迟（毫秒 ✓）✓（Q08 ✓ —— 7 天 ✓）。
MAX_DELAY_MILLS = 604800000
#: 批量上限 ✓（Q11 ✓）。
MAX_BATCH_SIZE = 100
#: 附加属性上限 ✓（Q07 ✓）。
MAX_ATTRS = 32
#: 最大重试次数 ✓（Q15 ✓）。
MAX_RETRY = 5
#: 消息 ID 最长长度 ✓（Q03 ✓）。
MAX_MESSAGE_ID_LENGTH = 64
#: 主题 / 路由键 / 标签最长长度 ✓（Q04/Q05/Q06 ✓）。
MAX_TOPIC_LENGTH = 128

#: 待投递 ✓（Q14 ✓）。
STATUS_PENDING = "PENDING"
#: 已投递 ✓（Q14 ✓ —— **终态** ✓）。
STATUS_SENT = "SENT"
#: 投递失败 ✓（Q14 ✓）。
STATUS_FAILED = "FAILED"

_MESSAGE_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]+$")
_NAME_PATTERN = re.compile(r"^[A-Za-z0-9_:.-]*$")


def message_type_level(message_type: str) -> int:
    """取**投递等级的序数** ✓（Q02 ✓ —— 未知 → -1 ✓）。"""
    if message_type == TYPE_RAPID:
        return 0
    if message_type == TYPE_CONFIRM:
        return 1
    if message_type == TYPE_RELIANT:
        return 2
    return -1


def normalize_message_type(message_type: Optional[str]) -> str:
    """归一化**投递等级** ✓（Q02 ✓ —— **空 → 默认 `RAPID`** ✓）。"""
    if not message_type:
        return TYPE_RAPID
    return "" if message_type_level(message_type) < 0 else message_type


def truncate_delay(delay_mills: int) -> int:
    """归一化**延迟毫秒数** ✓（Q08 ✓ —— **超上限截断** ✓）。"""
    if delay_mills <= 0:
        return 0
    if delay_mills > MAX_DELAY_MILLS:
        return MAX_DELAY_MILLS
    return delay_mills


def validate_message_id(message_id: Optional[str]) -> bool:
    """校验**消息 ID** ✓（Q03 ✓）。"""
    if not message_id or len(message_id) > MAX_MESSAGE_ID_LENGTH:
        return False
    return _MESSAGE_ID_PATTERN.match(message_id) is not None


def _validate_name_segment(value: str) -> bool:
    """校验**主题 / 路由键 / 标签** ✓（Q04/Q05/Q06 ✓）。"""
    if len(value) > MAX_TOPIC_LENGTH:
        return False
    return _NAME_PATTERN.match(value) is not None


@dataclass
class Message:
    """**统一消息模型** ✓（Q01 ✓ —— 字段名跨语言完全一致 ✓）。"""

    message_id: str = ""
    topic: str = ""
    routing_key: str = ""
    tag: str = ""
    attrs: Dict[str, str] = field(default_factory=dict)
    delay_mills: int = 0
    message_type: str = TYPE_RAPID


def validate(message: Optional[Message]) -> str:
    """校验**消息** ✓（Q02/Q04/Q05/Q06/Q07 ✓）。"""
    if message is None:
        return CODE_INVALID_PARAM
    if not message.topic:
        return CODE_INVALID_TOPIC
    if not _validate_name_segment(message.topic):
        return CODE_INVALID_TOPIC
    if not _validate_name_segment(message.routing_key):
        return CODE_INVALID_PARAM
    if not _validate_name_segment(message.tag):
        return CODE_INVALID_PARAM
    if message_type_level(message.message_type) < 0:
        return CODE_INVALID_MESSAGE_TYPE
    if len(message.attrs) > MAX_ATTRS:
        return CODE_INVALID_PARAM
    for key, value in message.attrs.items():
        if not key or len(key) > 64 or len(value) > 512:
            return CODE_INVALID_PARAM
    return CODE_OK


def normalize_batch_size(count: int) -> bool:
    """校验**批量条数** ✓（Q11 ✓）。"""
    return 0 < count <= MAX_BATCH_SIZE


def can_transit(from_status: Optional[str], to_status: Optional[str]) -> bool:
    """判断状态**能否流转** ✓（Q14 ✓）。

    规则 ✓：`PENDING` → `SENT` ✓ `PENDING` → `FAILED` ✓ `FAILED` → `PENDING` ✓ ——
    `SENT` 是**终态** ✓ 不可再变 ✓。
    """
    if not from_status or not to_status:
        return False
    if from_status == STATUS_PENDING:
        return to_status in (STATUS_SENT, STATUS_FAILED)
    if from_status == STATUS_FAILED:
        return to_status == STATUS_PENDING
    return False


@dataclass
class _Stored:
    """**落库的可靠消息** ✓（Q13/Q14/Q15 ✓）。"""

    message: Message
    status: str = STATUS_PENDING
    try_count: int = 0


class Memory:
    """**内存 provider** ✓（Q01 ✓ —— **零依赖** ✓）。"""

    def __init__(self, capacity: int = 0) -> None:
        """造 provider ✓（**容量 ≤ 0 → 不限** ✓ —— Q20 ✓）。"""
        self._capacity = capacity
        self._queue: List[Message] = []
        self._stored: Dict[str, _Stored] = {}
        self._acked: Dict[str, bool] = {}
        self._seen: Dict[str, bool] = {}
        self._counter = 0

    def _new_message_id(self) -> str:
        """造**消息 ID** ✓（Q03 ✓ —— 非空 ✓）。"""
        self._counter += 1
        return f"msg-{self._counter}"

    def send(self, message: Optional[Message]) -> Tuple[bool, str, str]:
        """发一条 ✓（Q10/Q13/Q16/Q20 ✓）。"""
        if message is None:
            return False, CODE_INVALID_PARAM, ""
        normalized = Message(
            message_id=message.message_id,
            topic=message.topic,
            routing_key=message.routing_key,
            tag=message.tag,
            attrs=dict(message.attrs),
            delay_mills=truncate_delay(message.delay_mills),
            message_type=normalize_message_type(message.message_type),
        )
        if not normalized.message_id:
            normalized.message_id = self._new_message_id()
        code = validate(normalized)
        if code != CODE_OK:
            return False, code, normalized.message_id
        # **幂等投递** ✓（Q16 ✓）
        if self._seen.get(normalized.message_id):
            return True, CODE_OK, normalized.message_id
        if self._capacity > 0 and len(self._queue) >= self._capacity:
            return False, CODE_QUOTA_EXCEEDED, normalized.message_id
        # **可靠消息先落库** ✓（Q13 ✓）
        if normalized.message_type == TYPE_RELIANT:
            self._stored[normalized.message_id] = _Stored(message=normalized)
        self._queue.append(normalized)
        self._seen[normalized.message_id] = True
        if normalized.message_type == TYPE_RELIANT:
            self._stored[normalized.message_id].status = STATUS_SENT
        return True, CODE_OK, normalized.message_id

    def send_batch(self, messages: List[Message]) -> Dict[str, object]:
        """批量发 ✓（Q11 ✓）。"""
        if not normalize_batch_size(len(messages)):
            return {"ok": False, "code": CODE_INVALID_PARAM, "ids": [], "failed": []}
        ids: List[str] = []
        failed: List[str] = []
        code = CODE_OK
        for message in messages:
            success, send_code, message_id = self.send(message)
            if not success:
                code = send_code
                failed.append(message_id)
                continue
            ids.append(message_id)
        return {"ok": code == CODE_OK, "code": code, "ids": ids, "failed": failed}

    def consume(self, topic: str = "", routing_key: str = "", tag: str = "") -> List[Message]:
        """消费 ✓（Q12 ✓）。"""
        out: List[Message] = []
        kept: List[Message] = []
        for message in self._queue:
            if topic and message.topic != topic:
                kept.append(message)
                continue
            if routing_key and message.routing_key != routing_key:
                kept.append(message)
                continue
            if tag and message.tag != tag:
                kept.append(message)
                continue
            if self._acked.get(message.message_id):
                # 已确认 → **不再重复消费** ✓（Q19 ✓）
                continue
            out.append(message)
        self._queue = kept
        return out

    def ack(self, message_id: str) -> str:
        """确认 ✓（Q19 ✓ —— **幂等** ✓）。"""
        self._acked[message_id] = True
        return CODE_OK

    def retry(self, message_id: str) -> str:
        """重试 ✓（Q15/Q14 ✓）。"""
        entry = self._stored.get(message_id)
        if entry is None:
            return CODE_INVALID_PARAM
        if entry.try_count >= MAX_RETRY:
            return CODE_DELIVERY_FAILED
        entry.try_count += 1
        if can_transit(entry.status, STATUS_PENDING):
            entry.status = STATUS_PENDING
        # 重试**不生成新消息 ID** ✓（Q15 ✓）
        self._queue.append(entry.message)
        return CODE_OK

    def initial_status(self, message_id: str) -> Optional[str]:
        """取**落库那一刻的状态** ✓（Q13/Q14 ✓ —— 恒为 `PENDING` ✓）。"""
        return STATUS_PENDING if message_id in self._stored else None

    def status(self, message_id: str) -> Optional[str]:
        """取**当前状态** ✓（Q14 ✓）。"""
        entry = self._stored.get(message_id)
        return entry.status if entry is not None else None

    def queue_size(self) -> int:
        """取**队列长度** ✓（Q20 ✓）。"""
        return len(self._queue)
