"""消息队列语料对照 ✓（Q01~Q20 ✓）。

与 Go / Java / PHP / Rust 跑**同一份语料** ✓。
"""

from __future__ import annotations

import json
import os

import pytest

from pboot.mq import (
    CODE_OK,
    CODES,
    MAX_ATTRS,
    MAX_BATCH_SIZE,
    MAX_DELAY_MILLS,
    MAX_RETRY,
    TYPE_RAPID,
    TYPE_RELIANT,
    Memory,
    Message,
    can_transit,
    message_type_level,
    normalize_batch_size,
    normalize_message_type,
    truncate_delay,
    validate,
    validate_message_id,
)

CORPUS_PATH = os.path.join(os.path.dirname(__file__), "..", "testdata", "mq_corpus.json")


def corpus() -> dict:
    """读语料 ✓。"""
    with open(CORPUS_PATH, encoding="utf-8") as handle:
        return json.load(handle)


def _message(topic="", routing_key="", tag="", attrs=None) -> Message:
    """造消息 ✓。"""
    return Message(
        topic=topic, routing_key=routing_key, tag=tag, attrs=dict(attrs or {})
    )


def test_corpus_type():
    """逐条核对**投递等级** ✓（Q02 ✓）。"""
    for item in corpus()["type_cases"]:
        item_id = item["id"]
        message_type = item.get("message_type", "")
        if "expect_type" in item:
            assert normalize_message_type(message_type) == item["expect_type"], item_id + " 等级"
            continue
        if "expect_code" in item:
            assert message_type_level(message_type) == -1, item_id + " 应非法"
            continue
        if "expect_level" in item:
            assert message_type_level(normalize_message_type(message_type)) == int(
                item["expect_level"]
            ), item_id + " 等级序数"


def test_corpus_validate():
    """逐条核对**消息校验** ✓（Q04/Q05/Q06/Q07 ✓）。"""
    for item in corpus()["validate_cases"]:
        message = _message(
            item.get("topic", ""),
            item.get("routing_key", ""),
            item.get("tag", ""),
            item.get("attrs", {}),
        )
        assert validate(message) == item.get("expect_code", ""), item["id"] + " 校验码"


def test_corpus_delay():
    """逐条核对**延迟归一化** ✓（Q08 ✓）。"""
    for item in corpus()["delay_cases"]:
        assert truncate_delay(int(item.get("delay_mills", 0))) == int(
            item.get("expect_truncated", 0)
        ), item["id"] + " 延迟"


def test_corpus_id():
    """逐条核对**消息 ID** ✓（Q03 ✓）。"""
    for item in corpus()["id_cases"]:
        item_id = item["id"]
        message_id = item.get("message_id", "")
        if "expect_valid" in item:
            assert validate_message_id(message_id) == item["expect_valid"], item_id + " ID 合法性"
            continue
        if item.get("expect_generated"):
            memory = Memory(0)
            success, _, generated = memory.send(_message("order.created"))
            assert success
            assert generated != "", item_id + " 应自动生成 ID"


def test_corpus_batch():
    """逐条核对**批量发送** ✓（Q11 ✓）。"""
    for item in corpus()["batch_cases"]:
        count = int(item.get("count", 0))
        messages = [_message("order.created") for _ in range(count)]
        memory = Memory(0)
        result = memory.send_batch(messages)
        assert result["code"] == item.get("expect_code", ""), item["id"] + " 批量码"
        if item.get("expect_code") == "OK":
            assert len(result["ids"]) == count, item["id"] + " 消息数"


def test_corpus_state():
    """逐条核对**落库与状态机** ✓（Q13/Q14/Q15/Q16 ✓）。"""
    for item in corpus()["state_cases"]:
        item_id = item["id"]
        if item.get("action") == "send_twice_same_id":
            memory = Memory(0)
            message = _message("order.created")
            message.message_id = "m1"
            memory.send(message)
            _, code, _ = memory.send(message)
            assert code == item.get("expect_code", ""), item_id + " 码"
            assert memory.queue_size() == int(
                item.get("expect_queue_size", 0)
            ), item_id + " 队列长度"
            continue
        if "from" in item:
            assert can_transit(item["from"], item.get("to", "")) == item.get(
                "expect_valid", False
            ), item_id + " 状态流转"
            continue
        if "expect_retry_allowed" in item:
            memory = Memory(0)
            message = _message("order.created")
            message.message_id = "m1"
            message.message_type = TYPE_RELIANT
            memory.send(message)
            for _ in range(int(item.get("try_count", 0))):
                memory.retry("m1")
            assert (memory.retry("m1") == CODE_OK) == item["expect_retry_allowed"], (
                item_id + " 可重试"
            )
            continue
        if "expect_initial_status" in item:
            memory = Memory(0)
            message = _message("order.created")
            message.message_id = "m1"
            message.message_type = item.get("message_type", "")
            memory.send(message)
            initial = memory.initial_status("m1")
            if initial is None:
                assert item["expect_initial_status"] == "", item_id + " 状态应不存在"
                continue
            assert initial == item["expect_initial_status"], item_id + " 初始状态"
            if "expect_after_send_status" in item:
                assert memory.status("m1") == item["expect_after_send_status"], (
                    item_id + " 投递后状态"
                )


def test_corpus_consume():
    """逐条核对**消费与确认** ✓（Q12/Q19/Q20 ✓）。"""
    for item in corpus()["consume_cases"]:
        item_id = item["id"]
        action = item.get("action", "")
        if action == "consume_by_topic":
            memory = Memory(0)
            first = _message("order.created")
            first.message_id = "m1"
            second = _message("order.paid")
            second.message_id = "m2"
            memory.send(first)
            memory.send(second)
            _assert_count(item_id, item, len(memory.consume("order.created")))
        elif action == "consume_by_tag":
            memory = Memory(0)
            first = _message("order.created")
            first.message_id = "m1"
            first.tag = "vip"
            second = _message("order.created")
            second.message_id = "m2"
            second.tag = "normal"
            memory.send(first)
            memory.send(second)
            _assert_count(item_id, item, len(memory.consume("order.created", "", "vip")))
        elif action == "consume_empty":
            memory = Memory(0)
            _assert_count(item_id, item, len(memory.consume("order.created")))
        elif action == "consume_twice":
            memory = Memory(0)
            message = _message("order.created")
            message.message_id = "m1"
            memory.send(message)
            memory.consume("order.created")
            _assert_count(item_id, item, len(memory.consume("order.created")))
        elif action == "confirm_twice":
            memory = Memory(0)
            memory.ack("m1")
            assert memory.ack("m1") == item.get("expect_code", ""), item_id + " 确认码"
        elif action == "confirm_then_consume":
            memory = Memory(0)
            message = _message("order.created")
            message.message_id = "m1"
            memory.send(message)
            memory.ack("m1")
            _assert_count(item_id, item, len(memory.consume("order.created")))
        elif action == "capacity_exceeded":
            memory = Memory(1)
            first = _message("order.created")
            first.message_id = "m1"
            memory.send(first)
            second = _message("order.created")
            second.message_id = "m2"
            _, code, _ = memory.send(second)
            assert code == item.get("expect_code", ""), item_id + " 容量码"
        elif action == "consume_then_send":
            memory = Memory(1)
            first = _message("order.created")
            first.message_id = "m1"
            memory.send(first)
            memory.consume("order.created")
            second = _message("order.created")
            second.message_id = "m2"
            _, code, _ = memory.send(second)
            assert code == item.get("expect_code", ""), item_id + " 码"
        else:
            pytest.fail(item_id + " 未知 action")


def _assert_count(item_id, item, count):
    """断言条数 ✓。"""
    if "expect_count" in item:
        assert count == int(item["expect_count"]), item_id + " 条数"


def test_corpus_defaults():
    """核对**默认值与错误码** ✓（Q01/Q02/Q04~Q11/Q17/Q18 ✓）。"""
    defaults = corpus()["defaults_case"]
    assert defaults["default_message_type"] == TYPE_RAPID
    assert MAX_DELAY_MILLS == defaults["max_delay_mills"]
    assert MAX_BATCH_SIZE == defaults["max_batch_size"]
    assert MAX_ATTRS == defaults["max_attrs"]
    assert MAX_RETRY == defaults["max_retry"]
    assert len(defaults["expect_codes"]) == len(CODES)
    for code in defaults["expect_codes"]:
        assert code in CODES
