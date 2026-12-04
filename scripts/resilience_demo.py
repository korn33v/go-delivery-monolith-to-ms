#!/usr/bin/env python3
"""Проверяемые демонстрации для уже запущенного compose.saga.yaml."""
import argparse
import base64
from contextlib import contextmanager
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

from saga_demo import API, COMPOSE, command, wait_for

STOCK = os.getenv("STOCK_API", "http://localhost:8082")
PAYMENT = os.getenv("PAYMENT_API", "http://localhost:8084")
TOPIC = "seminar.notifications.v1"


def request(url, expected=None, *, method="GET", body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        response = urllib.request.urlopen(req, timeout=8)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        raw = response.read().decode()
        status, headers = response.code, response.headers
    assert expected is None or status == expected, (status, expected, url, raw)
    return status, headers, raw


def fault(service, mode, count=0):
    request(service + "/__demo/fault", 204, method="PUT", body={"mode": mode, "count": count})


def reset_breaker():
    request(API + "/__demo/breaker/reset", 204, method="POST")


@contextmanager
def restored(service, reset=lambda: None):
    fault(service, "off")
    reset()
    try:
        yield
    finally:
        fault(service, "off")
        reset()


def logs(service):
    result = command(COMPOSE + ["logs", "--no-color", "--no-log-prefix", "--since", "2m", service],
                     capture_output=True)
    return [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]


def retry_log(trace, outcome):
    entries = [entry for entry in logs("gateway") if entry.get("trace_id") == trace]
    delays = [entry["delay"] for entry in entries if entry["msg"] == "retry scheduled"]
    finished = any(entry.get("attempt") == 3 and entry.get("outcome") == outcome for entry in entries)
    return finished and delays == [200_000_000, 400_000_000]


def retry():
    url = API + "/api/v1/stock/1"
    with restored(STOCK):
        fault(STOCK, "temporary", 2)
        request(url + "?resilience=direct", 502)
        fault(STOCK, "temporary", 2)
        _, headers, _ = request(url + "?resilience=retry", 200)
        trace = headers["X-Trace-ID"]
        wait_for("3 попытки с успешным итогом", lambda: retry_log(trace, "success"), bool, seconds=10)
        fault(STOCK, "down")
        _, headers, _ = request(url + "?resilience=retry", 502)
        trace = headers["X-Trace-ID"]
        wait_for("3 попытки исчерпаны", lambda: retry_log(trace, "error"), bool, seconds=10)
        fault(STOCK, "slow")
        request(url + "?resilience=retry", 502)
        print("Retry: без повторов HTTP 502, после 200/400 мс — 200, исчерпание и медленный ответ — 502")


def stock_state():
    payload = request(API + "/metrics", 200)[2]
    return next(state for value, state in enumerate(("CLOSED", "OPEN", "HALF_OPEN"))
                if f"stock_breaker_state {value}" in payload.splitlines())


def circuit_breaker():
    url = API + "/api/v1/stock/1"
    with restored(STOCK, reset_breaker):
        request(url, 200)
        assert stock_state() == "CLOSED"
        fault(STOCK, "down")
        for _ in range(3):
            request(url, 502)
        assert stock_state() == "OPEN"
        request(url, 503)
        # OPEN replies 503 until the first permitted probe reaches Stock and yields 502.
        wait_for("неуспешная проба", lambda: request(url)[0], lambda code: code == 502, seconds=15)
        assert stock_state() == "OPEN"
        request(url, 503)
        fault(STOCK, "off")
        wait_for("успешная проба", lambda: request(url)[0], lambda code: code == 200, seconds=15)
        assert stock_state() == "CLOSED"
        request(url, 200)
        print("Circuit Breaker: CLOSED → OPEN → HALF_OPEN → OPEN → HALF_OPEN → CLOSED")


def degradation():
    with restored(PAYMENT):
        _, _, body = request(API + "/api/v1/orders", 202, method="POST",
                             body={"product_id": 1, "quantity": 1, "demo_failure": "payment"})
        order_id = json.loads(body)["id"]
        url = API + "/api/v1/orders/" + order_id + "/details"
        full = wait_for("тестовый отказ оплаты проведён в Saga",
                        lambda: json.loads(request(url, 200)[2]),
                        lambda order: order["saga_state"] == "CANCELLED" and order["payment_status"] == "available")
        fault(PAYMENT, "slow")
        start = time.monotonic()
        partial = json.loads(request(url, 200)[2])
        assert partial["degraded"] and partial["payment"] is None and partial["payment_status"] == "unavailable", partial
        assert partial["saga_state"] == full["saga_state"] and partial["status"] == full["status"], partial
        print(f"Деградация за {time.monotonic()-start:.2f} с: {json.dumps(partial, ensure_ascii=False)}")
        request(API + "/api/v1/orders/order-missing/details", 404)
        fault(PAYMENT, "off")
        recovered = json.loads(request(url, 200)[2])
        assert recovered == full and full["payment"]["state"] == "DECLINED" and not full["degraded"], recovered
        print("Graceful Degradation: полный → частичный → полный; неизвестный заказ — HTTP 404")


def kafka(tool, *args, **kwargs):
    return command(COMPOSE + ["exec", "-T", "kafka", f"/opt/kafka/bin/kafka-{tool}.sh",
                              "--bootstrap-server", "kafka:9092", *args], capture_output=True, **kwargs).stdout


def dlq():
    marker = uuid.uuid4().hex
    cases = [("first", '{"text":"first"}'), ("bad", "{broken"),
             ("next", '{"text":"next"}'), ("retry", '{"text":"recover","temporary_failures":2}')]
    payload = "".join(f"message-id:{marker}-{name},correlation-id:{marker}|{marker}-{name}|{body}\n"
                      for name, body in cases)
    target = TOPIC + ".dlq"
    offset = lambda: int(kafka("get-offsets", "--topic", target, "--time", "-1").strip().rsplit(":", 1)[1])
    start = offset()
    kafka("console-producer", "--topic", TOPIC,
          "--property", "parse.key=true", "--property", "parse.headers=true",
          "--property", "key.separator=|", "--property", "headers.delimiter=|", input=payload)

    def processed():
        expected = {(marker + "-first", 1), (marker + "-next", 1), (marker + "-retry", 3)}
        seen = {(entry.get("key"), entry.get("attempt")) for entry in logs("order-service")
                if entry.get("msg") == "seminar message processed"}
        return expected <= seen

    wait_for("корректные сообщения и восстановление с третьей попытки", processed, bool)
    count = offset() - start
    assert count == 1, count
    batch = kafka("console-consumer", "--topic", target, "--partition", "0", "--offset", str(start),
                  "--max-messages", str(count), "--timeout-ms", "10000")
    letter, = [json.loads(line) for line in batch.splitlines() if line]
    assert letter["source_topic"] == TOPIC and letter["source_partition"] == 0 and letter["source_offset"] >= 0, letter
    assert letter["attempts"] == 1 and letter["error"] and letter["message_id"] == marker + "-bad", letter
    assert letter["correlation_id"] == marker and base64.b64decode(letter["original_payload"]) == b"{broken", letter
    print("DLQ: корректное → карантин → корректное → успех с третьей попытки")
    print(json.dumps(letter, ensure_ascii=False))


if __name__ == "__main__":
    scenarios = {"retry": retry, "circuit-breaker": circuit_breaker,
                 "dlq": dlq, "graceful-degradation": degradation}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=scenarios)
    try:
        scenarios[parser.parse_args().scenario]()
    except (AssertionError, OSError, ValueError, KeyError, StopIteration, subprocess.SubprocessError) as error:
        print(f"Демонстрация не прошла: {error}", file=sys.stderr)
        if getattr(error, "stderr", None):
            print(error.stderr, file=sys.stderr)
        sys.exit(1)
