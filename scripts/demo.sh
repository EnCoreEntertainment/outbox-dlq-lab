#!/usr/bin/env bash
# scripts/demo.sh - self-contained demo for outbox-dlq-lab.
# Recreates the stack from scratch, runs every scenario and writes the full
# transcript to docs/demo.log.
set -Eeuo pipefail

cd "$(dirname "$0")/.."
mkdir -p docs

export API_PORT="${API_PORT:-8080}"
export POSTGRES_PORT="${POSTGRES_PORT:-5432}"
export RABBITMQ_PORT="${RABBITMQ_PORT:-5672}"
export RABBITMQ_MANAGEMENT_PORT="${RABBITMQ_MANAGEMENT_PORT:-15672}"
export MOCK_TARGET_PORT="${MOCK_TARGET_PORT:-9000}"
export CONSUMER_ADMIN_PORT="${CONSUMER_ADMIN_PORT:-9092}"
export API_KEYS="${API_KEYS:-demo}"

python3 - <<'PY'
import datetime as dt
import json
import os
import shlex
import subprocess
import sys
import time
import traceback
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path.cwd()
LOG_PATH = ROOT / "docs" / "demo.log"
API_PORT = os.environ.get("API_PORT", "8080")
MOCK_PORT = os.environ.get("MOCK_TARGET_PORT", "9000")
CONSUMER_PORT = os.environ.get("CONSUMER_ADMIN_PORT", "9092")
API_BASE = f"http://localhost:{API_PORT}"
MOCK_BASE = f"http://localhost:{MOCK_PORT}"
CONSUMER_BASE = f"http://localhost:{CONSUMER_PORT}"
API_KEYS = os.environ.get("API_KEYS", "demo")
API_KEY = next((k.strip() for k in API_KEYS.split(",") if k.strip()), "demo")
RUN_STARTED = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Tee:
    def __init__(self, path: Path):
        self._file = open(path, "w", encoding="utf-8")

    def write(self, data):
        sys.__stdout__.write(data)
        self._file.write(data)
        self._file.flush()
        return len(data)

    def flush(self):
        sys.__stdout__.flush()
        self._file.flush()


tee = Tee(LOG_PATH)
sys.stdout = tee
sys.stderr = tee


def section(title: str):
    print()
    print("=" * 78)
    print(title)
    print("=" * 78)


def fail(message: str):
    raise AssertionError(message)


def run_cmd(args, quiet=False, extra_env=None):
    cmd = ["docker", "compose"] + args
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    print("$ " + " ".join(shlex.quote(part) for part in cmd))
    proc = subprocess.run(
        cmd,
        cwd=str(ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    output = proc.stdout.strip()
    if output and not quiet:
        for line in output.splitlines():
            print("  " + line)
    if proc.returncode != 0:
        fail(f"command failed ({proc.returncode}): {' '.join(cmd)}\n{output}")
    return output


def http_raw(method: str, url: str, headers=None, data=None, timeout=15):
    req = urllib.request.Request(url, data=data, method=method)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read(), dict(resp.headers)
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read(), dict(exc.headers)


def pretty(raw: bytes) -> str:
    try:
        obj = json.loads(raw.decode("utf-8"))
    except Exception:
        return raw.decode("utf-8", errors="replace")
    return json.dumps(obj, ensure_ascii=False, indent=2)


def show_response(status: int, raw: bytes):
    print(f"<- HTTP {status}")
    print(pretty(raw))


def api(method: str, path: str, *, body=None, expect=None, quiet=False):
    hdrs = {"Accept": "application/json", "X-Api-Key": API_KEY}
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    if not quiet:
        print(f"-> {method} {path}")
    status, raw, _ = http_raw(method, API_BASE + path, headers=hdrs, data=data)
    if not quiet:
        show_response(status, raw)
    if expect is not None and status != expect:
        fail(f"{method} {path}: expected HTTP {expect}, got {status}: {raw.decode('utf-8', 'replace')}")
    return status, raw


def api_json(method: str, path: str, *, expect=None, **kwargs):
    status, raw = api(method, path, expect=expect, **kwargs)
    return status, json.loads(raw.decode("utf-8")), raw


def mock_get(path: str, expect=200):
    status, raw, _ = http_raw("GET", MOCK_BASE + path)
    if status != expect:
        fail(f"GET {MOCK_BASE + path}: expected {expect}, got {status}: {raw!r}")
    return json.loads(raw.decode("utf-8"))


def consumer_post(path: str, body):
    status, raw, _ = http_raw(
        "POST", CONSUMER_BASE + path,
        headers={"Content-Type": "application/json"},
        data=json.dumps(body).encode("utf-8"),
    )
    return status, raw


def consumer_status():
    status, raw, _ = http_raw("GET", CONSUMER_BASE + "/admin/status")
    if status != 200:
        fail(f"consumer /admin/status: HTTP {status}: {raw!r}")
    return json.loads(raw.decode("utf-8"))


def wait_http(url: str, timeout: float, what: str):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            status, raw, _ = http_raw("GET", url, timeout=3)
            if status == 200:
                return
            last = f"HTTP {status}"
        except Exception as exc:
            last = str(exc)
        time.sleep(0.5)
    fail(f"timed out after {timeout}s waiting for {what} at {url} (last: {last})")


def wait_until(what: str, timeout: float, cond, interval=0.3):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            value = cond()
            if value:
                return value
        except Exception as exc:
            last = str(exc)
        time.sleep(interval)
    fail(f"timed out after {timeout}s waiting for {what} (last: {last})")


def psql(sql: str) -> str:
    out = run_cmd(
        ["exec", "-T", "postgres", "psql", "-U", "outbox", "-d", "outbox_lab", "-tAc", sql],
        quiet=True,
    )
    return out.strip()


def create_order(customer_id: str, amount_minor: int, quiet=False):
    status, raw = api(
        "POST", "/v1/orders",
        body={"customer_id": customer_id, "amount_minor": amount_minor},
        expect=201, quiet=quiet,
    )
    body = json.loads(raw.decode("utf-8"))
    return body["order"], body["event_id"], raw


def get_order(order_id: str):
    _, body, _ = api_json("GET", f"/v1/orders/{order_id}", expect=200, quiet=True)
    return body


def get_target_count(event_id: str) -> int:
    status, raw, _ = http_raw("GET", f"{MOCK_BASE}/events/{event_id}")
    if status == 404:
        return 0
    if status != 200:
        fail(f"GET mock-target /events/{event_id}: HTTP {status}: {raw!r}")
    return json.loads(raw.decode("utf-8"))["delivery_count"]


def wait_order_confirmed(order_id: str, timeout=20):
    def check():
        order = get_order(order_id)
        return order if order["status"] == "confirmed" else None

    return wait_until(f"order {order_id} confirmed", timeout, check)


def wait_delivery(event_id: str, expected: int = 1, timeout=20):
    return wait_until(
        f"mock-target delivery_count={expected} for {event_id}",
        timeout,
        lambda: get_target_count(event_id) == expected,
    )


def metric_lines(text: str, prefixes):
    lines = []
    for line in text.splitlines():
        if line.startswith("#"):
            continue
        if any(line.startswith(prefix) for prefix in prefixes):
            lines.append(line)
    return "\n".join(lines)


def get_metrics(base: str, prefixes):
    status, raw, _ = http_raw("GET", base + "/metrics")
    if status != 200:
        fail(f"GET {base}/metrics: HTTP {status}")
    return metric_lines(raw.decode("utf-8"), prefixes)


def main():
    print(f"outbox-dlq-lab demo started at {RUN_STARTED}")
    print(f"API: {API_BASE}  mock-target: {MOCK_BASE}  consumer admin: {CONSUMER_BASE}")

    # ------------------------------------------------------------------
    section("0. Recreate stack from scratch (docker compose down -v; up -d)")
    run_cmd(["down", "-v", "--remove-orphans"], quiet=True)
    image_exists = subprocess.run(
        ["docker", "image", "inspect", "outbox-dlq-lab:local"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    ).returncode == 0
    if os.environ.get("DEMO_REBUILD") == "1" or not image_exists:
        # First run (or DEMO_REBUILD=1): build the image from the current tree.
        run_cmd(["up", "-d", "--build"])
    else:
        # Image already built from this tree; reuse it so repeated demo runs
        # start fast (set DEMO_REBUILD=1 to force a rebuild).
        run_cmd(["up", "-d"])
    print("Waiting for API /readyz, mock-target /healthz and consumer /healthz...")
    wait_http(API_BASE + "/readyz", 240, "API /readyz")
    wait_http(MOCK_BASE + "/healthz", 120, "mock-target /healthz")
    wait_http(CONSUMER_BASE + "/healthz", 120, "consumer /healthz")
    status, raw = api("GET", "/healthz", expect=200, quiet=True)
    print("healthz/readyz OK")

    # ------------------------------------------------------------------
    section("1. Happy path: POST /v1/orders -> outbox -> relay -> consumer -> confirmed")
    order, event_id, _ = create_order("demo-customer-1", 12500)
    print(f"created order {order['id']}, event_id={event_id}")
    wait_order_confirmed(order["id"], 20)
    wait_delivery(event_id, 1, 20)
    _, outbox, _ = api_json("GET", "/v1/outbox?limit=20", expect=200)
    item = next(x for x in outbox["items"] if x["event_id"] == event_id)
    print("outbox row after delivery:")
    print(json.dumps(item, ensure_ascii=False, indent=2))
    if item["published_at"] is None or item["dead"] or item["attempts"] != 0:
        fail(f"unexpected outbox state: {item}")
    print(f"order confirmed: {get_order(order['id'])['status']}; mock-target delivery_count={get_target_count(event_id)}")
    if psql(f"SELECT count(*) FROM processed_events WHERE event_id = '{event_id}'") != "1":
        fail("processed_events row missing")

    # ------------------------------------------------------------------
    section("2. Two relay processes at once -> SKIP LOCKED -> every event delivered once")
    run_cmd(["up", "-d", "--scale", "relay=2"], quiet=True)
    time.sleep(1.5)
    relay_count = subprocess.run(
        ["docker", "compose", "ps", "-q", "relay"], cwd=str(ROOT),
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    ).stdout.strip().splitlines()
    print(f"relay containers running: {len(relay_count)}")
    if len(relay_count) != 2:
        fail(f"expected 2 relay containers, got {len(relay_count)}")
    batch_orders = []
    for i in range(10):
        o, e, _ = create_order(f"demo-batch-{i}", 1000 + i, quiet=True)
        batch_orders.append((o["id"], e))
    for oid, eid in batch_orders:
        wait_order_confirmed(oid, 20)
        wait_delivery(eid, 1, 20)
    counts = [get_target_count(eid) for _, eid in batch_orders]
    print(f"10 orders delivered with delivery_count per event: {counts}")
    if any(c != 1 for c in counts):
        fail(f"duplicate or missing deliveries: {counts}")
    run_cmd(["up", "-d", "--scale", "relay=1"], quiet=True)
    time.sleep(0.5)

    # ------------------------------------------------------------------
    section("3. Crash between publish and published_at mark -> duplicate delivery, single business effect")
    before_stats = consumer_status()
    psql(f"UPDATE outbox SET published_at = NULL WHERE event_id = '{event_id}'")
    print(f"simulated crash: outbox.published_at reset to NULL for {event_id}")
    wait_until(
        "relay republishes and consumer skips duplicate",
        20,
        lambda: (
            psql(f"SELECT published_at IS NOT NULL FROM outbox WHERE event_id = '{event_id}'") == "t"
            and consumer_status()["duplicates"] > before_stats["duplicates"]
        ),
    )
    time.sleep(0.5)
    after_stats = consumer_status()
    processed = psql(f"SELECT count(*) FROM processed_events WHERE event_id = '{event_id}'")
    print(f"consumer duplicates counter: {before_stats['duplicates']} -> {after_stats['duplicates']}")
    print(f"processed_events rows for event: {processed}")
    print(f"mock-target delivery_count for event: {get_target_count(event_id)} (business effect applied once)")
    if processed != "1" or get_target_count(event_id) != 1:
        fail("duplicate delivery produced a second business effect")

    # ------------------------------------------------------------------
    section("4. RabbitMQ down -> orders still created, outbox grows, after restart all delivered")
    run_cmd(["stop", "rabbitmq"])
    outage_orders = []
    for i in range(3):
        o, e, _ = create_order(f"demo-outage-{i}", 2000 + i, quiet=True)
        outage_orders.append((o["id"], e))
    print(f"created 3 orders while RabbitMQ is stopped: {[o for o, _ in outage_orders]}")
    time.sleep(3.0)
    pending = psql(
        "SELECT count(*) FROM outbox WHERE published_at IS NULL AND dead = false AND attempts = 0 "
        "AND aggregate_id IN (%s)" % ",".join(f"'{oid}'" for oid, _ in outage_orders)
    )
    print(f"outbox rows pending (published_at NULL, attempts=0, dead=false): {pending}")
    if pending != "3":
        fail(f"expected 3 pending outbox rows during outage, got {pending}")
    run_cmd(["up", "-d", "--wait", "rabbitmq"], quiet=True)
    wait_http(MOCK_BASE + "/healthz", 30, "mock-target health")
    for oid, eid in outage_orders:
        wait_order_confirmed(oid, 30)
        wait_delivery(eid, 1, 30)
    print("after RabbitMQ restart all 3 outage orders are confirmed and delivered once")

    # ------------------------------------------------------------------
    section("5. FAIL_FIRST_N=3: 3 failed deliveries -> retry TTLs grow -> 4th attempt succeeds")
    run_cmd(["stop", "consumer"], quiet=True)
    run_cmd(["up", "-d", "--no-deps", "consumer"], quiet=True, extra_env={"FAIL_FIRST_N": "3"})
    wait_http(CONSUMER_BASE + "/healthz", 30, "consumer /healthz")
    st = consumer_status()
    print(f"consumer status after restart with FAIL_FIRST_N=3: {json.dumps(st)}")
    if st.get("fail_next") != 3:
        fail(f"expected fail_next=3, got {st}")
    started = time.time()
    order5, event5, _ = create_order("demo-fail3", 3333)
    print(f"created order {order5['id']} event_id={event5}")
    wait_order_confirmed(order5["id"], 80)
    elapsed = time.time() - started
    wait_delivery(event5, 1, 20)
    st_after = consumer_status()
    attempts = psql(f"SELECT attempts FROM outbox WHERE event_id = '{event5}'")
    print(f"order confirmed after {elapsed:.1f}s; outbox attempts={attempts}; consumer stats: {json.dumps(st_after)}")
    if elapsed < 45:
        fail(f"retries finished too fast for 5s+15s+30s TTLs: {elapsed:.1f}s")
    if attempts != "3" or st_after["failures"] < st["failures"] + 3:
        fail(f"expected 3 consumer failures, attempts={attempts}, stats={st_after}")
    logs = run_cmd(["logs", "--no-color", "--tail", "200", "consumer"], quiet=True)
    selected = [
        line for line in logs.splitlines()
        if event5 in line and (
            "scheduling retry" in line or "event processed" in line
        )
    ]
    print("consumer retry log excerpt:")
    for line in selected[-5:]:
        print("  " + line)
    # Restore consumer with FAIL_FIRST_N=0.
    run_cmd(["stop", "consumer"], quiet=True)
    run_cmd(["up", "-d", "--no-deps", "consumer"], quiet=True, extra_env={"FAIL_FIRST_N": "0"})
    wait_http(CONSUMER_BASE + "/healthz", 30, "consumer /healthz")

    # ------------------------------------------------------------------
    section("6. 5 failed deliveries -> DLQ -> GET /v1/dlq -> redrive -> successful processing")
    status, raw = consumer_post("/admin/fail-next", {"count": 5})
    if status != 200:
        fail(f"POST /admin/fail-next failed: {status} {raw!r}")
    print(f"consumer fail-next set: {raw.decode('utf-8').strip()}")
    order6, event6, _ = create_order("demo-dlq", 6666)
    print(f"created order {order6['id']} event_id={event6}")
    dlq_item = wait_until(
        "event appears in GET /v1/dlq",
        110,
        lambda: next(
            (x for x in api_json("GET", "/v1/dlq?limit=100", expect=200, quiet=True)[1]["items"]
             if x["event_id"] == event6),
            None,
        ),
        interval=1.0,
    )
    print("DLQ item:")
    print(json.dumps(dlq_item, ensure_ascii=False, indent=2))
    if dlq_item["attempts"] != 5 or not dlq_item["dead"]:
        fail(f"unexpected DLQ item: {dlq_item}")
    print(f"consumer status at DLQ: {json.dumps(consumer_status())}")
    status, raw = api("POST", f"/v1/dlq/{event6}/redrive", expect=200)
    print("redrive response:")
    print(pretty(raw))
    wait_order_confirmed(order6["id"], 20)
    wait_delivery(event6, 1, 20)
    _, dlq_after, _ = api_json("GET", "/v1/dlq?limit=100", expect=200, quiet=True)
    print(f"after redrive: order status={get_order(order6['id'])['status']}, "
          f"mock-target delivery_count={get_target_count(event6)}, DLQ count={dlq_after['count']}")
    if dlq_after["count"] != 0:
        fail(f"expected empty DLQ after redrive, got {dlq_after}")

    # ------------------------------------------------------------------
    section("7. Metrics snapshot")
    print("API /metrics (selected):")
    print(get_metrics(API_BASE, [
        "outbox_lab_orders_created_total",
        "outbox_lab_http_requests_total",
    ]))
    print()
    print("consumer /metrics (selected):")
    print(get_metrics(CONSUMER_BASE, [
        "outbox_lab_consumer_processed_total",
        "outbox_lab_consumer_duplicates_total",
        "outbox_lab_consumer_failures_total",
        "outbox_lab_consumer_retries_total",
        "outbox_lab_consumer_dead_total",
    ]))
    print()
    print("mock-target /metrics (selected):")
    print(get_metrics(MOCK_BASE, [
        "outbox_lab_mock_target_received_total",
        "outbox_lab_mock_target_rejected_total",
    ]))

    print()
    print("DEMO COMPLETED SUCCESSFULLY")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        print()
        print("DEMO FAILED")
        traceback.print_exc()
        sys.exit(1)
PY
