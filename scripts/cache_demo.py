#!/usr/bin/env python3
"""Проверки на реальном стенде. Выполняйте сценарии последовательно."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
import subprocess
from threading import Barrier
import time

from resilience_demo import request
from saga_demo import command, wait_for

DC = ["docker", "compose", "-f", "compose.saga.yaml", "-f", "compose.caching.yaml"]
OWNER = "http://localhost:8082"
REPLICA = "http://localhost:8182"
GATEWAY = "http://localhost:8080"
CARD = "/api/v1/stock/9001?view=catalog"
KEY = "stock:catalog:v1:product:9001"
VIEW = "gateway:catalog:v1:product:9001"
LIST = "stock:catalog:v1:list"
DB = 'db_queries_total{operation="card"}'


def dc(*args, env=None):
    result = command(DC + list(args), stdout=subprocess.PIPE, env=env, timeout=180)
    return result.stdout.strip()


def redis(*args):
    return dc("exec", "-T", "redis", "redis-cli", "--raw", *args)


def sql(query):
    return dc("exec", "-T", "postgres", "psql", "-U", "stock", "-d", "stock",
              "-v", "ON_ERROR_STOP=1", "-Atc", query)


def price():
    return int(sql("SELECT price_cents FROM products WHERE id=9001"))


def update(value):
    request(OWNER + "/__demo/catalog/9001/price", 204, method="PUT", body={"price_cents": value})


def read(host=OWNER):
    path = "/api/v1/catalog/9001" if host == GATEWAY else CARD
    return json.loads(request(host + path, 200)[2])["price_cents"]


def metrics(host=OWNER):
    body = request(host + "/metrics", 200)[2]
    return {line.rsplit(" ", 1)[0]: float(line.rsplit(" ", 1)[1])
            for line in body.splitlines() if line and not line.startswith("#")}


def measure(action, host=OWNER):
    before = metrics(host)
    start = time.monotonic()
    action()
    elapsed = time.monotonic() - start
    after = metrics(host)
    counters = [DB, "cache_hits_total", "cache_misses_total", "cache_coalesced_requests_total", "cache_fallback_total"]
    delta = {key: int(after.get(key, 0) - before.get(key, 0)) for key in counters}
    print(f"{host} {elapsed:.3f} s", delta, flush=True)
    return delta


def configure(replica=False, **changes):
    services = ["stock-service"] + (["stock-replica"] if replica else [])
    dc("up", "-d", "--no-deps", "--wait", "--wait-timeout", "90", *services, env={**os.environ, **changes})


@contextmanager
def mode(replica=False, **changes):
    try:
        configure(replica, **changes)
        yield
    finally:
        if replica:
            dc("stop", "stock-replica")
        configure()


def baseline():
    with mode(CACHE_MODE="off"):
        d = measure(lambda: [read() for _ in range(10)])
        assert d[DB] == 10 and d["cache_hits_total"] == 0, d


def aside():
    redis("DEL", KEY)
    cold = measure(read)
    assert cold[DB] == cold["cache_misses_total"] == 1, cold
    raw = json.loads(redis("GET", KEY))
    assert raw["price_cents"] == price() and int(redis("PTTL", KEY)) > 0
    print("Redis", raw)
    warm = measure(lambda: [read() for _ in range(9)])
    assert warm[DB] == 0 and warm["cache_hits_total"] == 9, warm


def local():
    for backend in ("local", "redis"):
        with mode(replica=True, CACHE_MODE=backend):
            old = price()
            redis("DEL", KEY)
            assert read() == old
            replica_cold = measure(lambda: read(REPLICA), REPLICA)
            assert replica_cold[DB] == int(backend == "local")
            update(old + 1)
            a, b = read(), read(REPLICA)
            print(f"{backend}: A={a} B={b} PostgreSQL={price()}")
            assert a == old + 1 and b == (old if backend == "local" else a)
            update(old)


def ttl():
    with mode(CACHE_MODE="redis", CACHE_TTL_SECONDS="3"):
        redis("DEL", KEY)
        old = read()
        sql(f"UPDATE products SET price_cents={old+1} WHERE id=9001")
        print("PostgreSQL", price(), "Redis", redis("GET", KEY), "PTTL ms", redis("PTTL", KEY))
        assert read() == old and price() == old + 1
        wait_for("истечение TTL", lambda: redis("EXISTS", KEY), lambda n: n == "0", seconds=6)
        assert read() == old + 1


def invalidation():
    redis("DEL", KEY)
    old = read()
    sql(f"UPDATE products SET price_cents={old+1} WHERE id=9001")
    assert read() == old
    print("До инвалидации: API", old, "PostgreSQL", price())
    update(old + 1)
    assert redis("EXISTS", KEY) == "0", "Stock key survived commit"
    assert read() == old + 1
    assert measure(read)[DB] == 0


def kafka_tool(tool, *args):
    return dc("exec", "-T", "kafka", f"/opt/kafka/bin/kafka-{tool}.sh",
              "--bootstrap-server", "kafka:9092", "--topic", "catalog.product-updated.v1", *args)


def event():
    def end_offset():
        return int(kafka_tool("get-offsets", "--time", "-1").rsplit(":", 1)[1])

    start = end_offset()
    redis("DEL", VIEW)
    old = read(GATEWAY)
    assert int(redis("TTL", VIEW)) > 0
    update(old + 1)
    event_id = sql("SELECT id FROM outbox_messages WHERE topic='catalog.product-updated.v1' AND message_key='9001' ORDER BY seq DESC LIMIT 1")
    def applied():
        return any(event_id in line and "product_event_applied" in line
                   for line in dc("logs", "--since", "1m", "gateway").splitlines())
    wait_for("consumer обработал конкретное событие", applied, bool, seconds=15)
    assert redis("EXISTS", VIEW) == "0" and read(GATEWAY) == old + 1
    end = end_offset()
    assert end > start, "Kafka offset did not advance"
    records = kafka_tool("console-consumer", "--partition", "0", "--offset", str(start),
                         "--max-messages", str(end - start), "--timeout-ms", "8000")
    events = [json.loads(line) for line in records.splitlines()]
    published = next(e for e in events if e["event_id"] == event_id)
    assert published["product_id"] == 9001 and published["version"] == 1
    print("Kafka", published)
    print("ProductUpdated", event_id, "→ DEL", VIEW, "→ цена", old + 1)


def burst():
    n = 50
    barrier = Barrier(n, timeout=5)
    def client(_):
        barrier.wait()
        return read()
    with ThreadPoolExecutor(max_workers=n) as pool:
        values = list(pool.map(client, range(n)))
    assert len(set(values)) == 1
    print("HTTP 200:", len(values))


def stampede():
    for enabled in ("false", "true"):
        with mode(CACHE_SINGLEFLIGHT=enabled, CACHE_DEMO_DELAY_MS="300"):
            redis("DEL", KEY)
            print("Singleflight", enabled, "симуляция задержки источника 300 ms")
            d = measure(burst)
            assert d[DB] > 1 if enabled == "false" else d[DB] == 1 and d["cache_coalesced_requests_total"] > 0, d


def failure():
    old = read()
    assert measure(read)[DB] == 0
    errors_before = metrics().get('cache_errors_total{operation="del"}', 0)
    try:
        dc("stop", "redis")
        update(old + 1)
        def fallback():
            for _ in range(5):
                assert read() == old + 1
        d = measure(fallback)
        assert d[DB] == d["cache_fallback_total"] == 5
        assert metrics().get('cache_errors_total{operation="del"}', 0) > errors_before
    finally:
        dc("up", "-d", "--wait", "redis")
    # A restored Redis may have an older on-disk value. Invalidate explicitly.
    redis("DEL", KEY)
    def recovered():
        return read() == old + 1 and redis("EXISTS", KEY) == "1"
    wait_for("Redis принимает записи после пробного запроса", recovered, bool, seconds=8)
    assert measure(read)[DB] == 0


SCENARIOS = {"cache-baseline": baseline, "local-vs-distributed": local, "cache-aside": aside,
             "cache-ttl": ttl, "cache-invalidation": invalidation, "cache-event-invalidation": event,
             "cache-stampede": stampede, "cache-failure": failure}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("scenario", choices=[*SCENARIOS, "reset", "all"])
    choice = parser.parse_args().scenario
    if choice == "reset":
        update(125000)
        redis("DEL", KEY, VIEW, LIST)
        print("Сброшены цена учебной кружки и три ключа стенда.")
        return
    for name in SCENARIOS if choice == "all" else [choice]:
        original = price()
        try:
            print("\n", name, flush=True)
            SCENARIOS[name]()
        finally:
            if price() != original:
                update(original)
            redis("DEL", KEY, VIEW)
        print("PASS", name, flush=True)


if __name__ == "__main__":
    main()
