"""Tests for event system"""

from datetime import datetime, timezone, timedelta
from psycopg import sql

from absurd_sdk import Absurd, JsonObject, TimeoutError, _normalize_event_timeout


def test_event_timeout_normalization_is_consistent():
    assert _normalize_event_timeout(None) is None
    assert _normalize_event_timeout(0) is None
    assert _normalize_event_timeout(-1) == 0
    assert _normalize_event_timeout(0.5) == 1
    assert _normalize_event_timeout(1.5) == 2


def _set_fake_now(conn, fake_time):
    """Set the fake timestamp for testing"""
    if fake_time is None:
        conn.execute("set absurd.fake_now = default")
    else:
        # SET doesn't support parameterized queries, need to format as string
        from psycopg import sql

        conn.execute(
            sql.SQL("set absurd.fake_now = '{}'").format(sql.SQL(fake_time.isoformat()))
        )


def _get_task(conn, queue, task_id):
    """Get task details"""
    query = sql.SQL(
        "select state, completed_payload from absurd.{table} where task_id = %s"
    ).format(table=sql.Identifier(f"t_{queue}"))
    result = conn.execute(query, (task_id,)).fetchone()
    if not result:
        return None
    return {"state": result[0], "completed_payload": result[1]}


def _get_run(conn, queue, run_id):
    """Get run details"""
    query = sql.SQL(
        "select state, wake_event, nullif(available_at, 'infinity'::timestamptz) as available_at from absurd.{table} where run_id = %s"
    ).format(table=sql.Identifier(f"r_{queue}"))
    result = conn.execute(query, (run_id,)).fetchone()
    if not result:
        return None
    return {"state": result[0], "wake_event": result[1], "available_at": result[2]}


def test_await_and_emit_event_flow(conn, queue_name):
    """Test the await and emit event flow"""
    queue = queue_name("event_flow")
    client = Absurd(conn, queue_name=queue)
    client.create_queue()

    event_name = f"test_event_{queue}"

    @client.register_task("waiter")
    def waiter_task(params, ctx):
        payload = ctx.await_event(event_name, timeout=60)
        return {"received": payload}

    spawned = client.spawn("waiter", {"step": 1})

    # Start processing, task should suspend waiting for event
    client.work_batch("worker1", 60, 1)

    sleeping_run = _get_run(conn, queue, spawned["run_id"])
    assert sleeping_run["state"] == "sleeping"
    assert sleeping_run["wake_event"] == event_name

    # Emit event
    payload: JsonObject = {"value": 42}
    client.emit_event(event_name, payload)

    # Task should now be pending
    pending_run = _get_run(conn, queue, spawned["run_id"])
    assert pending_run["state"] == "pending"

    # Resume and complete
    client.work_batch("worker1", 60, 1)

    task = _get_task(conn, queue, spawned["task_id"])
    assert task["state"] == "completed"
    assert task["completed_payload"] == {"received": payload}


def test_event_emitted_before_await_is_cached(conn, queue_name):
    """Test that events emitted before await are cached and retrieved"""
    queue = queue_name("cached_event")
    client = Absurd(conn, queue_name=queue)
    client.create_queue()

    event_name = f"cached_event_{queue}"
    payload: JsonObject = {"data": "pre-emitted"}

    # Emit event before task even exists
    client.emit_event(event_name, payload)

    @client.register_task("late-waiter")
    def late_waiter_task(params, ctx):
        received = ctx.await_event(event_name)
        return {"received": received}

    spawned = client.spawn("late-waiter", None)

    # Should complete immediately with cached event
    client.work_batch("worker1", 60, 1)

    task = _get_task(conn, queue, spawned["task_id"])
    assert task["state"] == "completed"
    assert task["completed_payload"] == {"received": payload}


def test_emit_event_is_first_write_wins(conn, queue_name):
    """Test that re-emitting the same event does not overwrite cached payload."""
    queue = queue_name("event_first_write")
    client = Absurd(conn, queue_name=queue)
    client.create_queue()

    event_name = f"stable_event_{queue}"
    first_payload: JsonObject = {"value": 1}
    second_payload: JsonObject = {"value": 2}

    first_emit_at = datetime(2024, 5, 1, 9, 0, 0, tzinfo=timezone.utc)
    _set_fake_now(conn, first_emit_at)
    client.emit_event(event_name, first_payload)

    _set_fake_now(conn, first_emit_at + timedelta(seconds=30))
    client.emit_event(event_name, second_payload)

    event_row = conn.execute(
        sql.SQL(
            "select payload, emitted_at from absurd.{table} where event_name = %s"
        ).format(table=sql.Identifier(f"e_{queue}")),
        (event_name,),
    ).fetchone()
    assert event_row is not None
    assert event_row[0] == first_payload
    assert event_row[1] == first_emit_at

    @client.register_task("late-waiter")
    def late_waiter_task(params, ctx):
        received = ctx.await_event(event_name)
        return {"received": received}

    spawned = client.spawn("late-waiter", None)
    client.work_batch("worker1", 60, 1)

    task = _get_task(conn, queue, spawned["task_id"])
    assert task["state"] == "completed"
    assert task["completed_payload"] == {"received": first_payload}


def test_await_event_with_timeout_expires_and_wakes_task(conn, queue_name):
    """Test that awaitEvent with timeout expires and wakes the task"""
    queue = queue_name("timeout_event")
    client = Absurd(conn, queue_name=queue)
    client.create_queue()

    event_name = f"timeout_event_{queue}"
    base_time = datetime(2024, 5, 1, 10, 0, 0, tzinfo=timezone.utc)
    timeout_seconds = 600

    _set_fake_now(conn, base_time)

    @client.register_task("timeout-waiter")
    def timeout_waiter_task(params, ctx):
        try:
            payload = ctx.await_event(event_name, timeout=timeout_seconds)
            return {"timedOut": False, "result": payload}
        except TimeoutError:
            return {"timedOut": True, "result": None}

    spawned = client.spawn("timeout-waiter", None)
    client.work_batch("worker1", 120, 1)

    # Check wait registration exists
    wait_count_query = sql.SQL("SELECT COUNT(*) FROM absurd.{table}").format(
        table=sql.Identifier(f"w_{queue}")
    )
    wait_count = conn.execute(wait_count_query).fetchone()[0]
    assert wait_count == 1

    sleeping_run = _get_run(conn, queue, spawned["run_id"])
    assert sleeping_run["state"] == "sleeping"
    assert sleeping_run["wake_event"] == event_name

    expected_wake = base_time + timedelta(seconds=timeout_seconds)
    assert sleeping_run["available_at"] == expected_wake

    _set_fake_now(conn, expected_wake + timedelta(seconds=1))
    client.work_batch("worker1", 120, 1)

    task = _get_task(conn, queue, spawned["task_id"])
    assert task["state"] == "completed"
    assert task["completed_payload"] == {"timedOut": True, "result": None}

    wait_count_after = conn.execute(wait_count_query).fetchone()[0]
    assert wait_count_after == 0


def test_multiple_tasks_can_await_same_event(conn, queue_name):
    """Test that multiple tasks can await the same event"""
    queue = queue_name("broadcast_event")
    client = Absurd(conn, queue_name=queue)
    client.create_queue()

    event_name = f"broadcast_event_{queue}"

    @client.register_task("multi-waiter")
    def multi_waiter_task(params, ctx):
        payload = ctx.await_event(event_name)
        return {"taskNum": params["taskNum"], "received": payload}

    tasks = [
        client.spawn("multi-waiter", {"taskNum": 1}),
        client.spawn("multi-waiter", {"taskNum": 2}),
        client.spawn("multi-waiter", {"taskNum": 3}),
    ]

    # All tasks suspend waiting for event
    client.work_batch("worker1", 60, 10)

    for spawned in tasks:
        task = _get_task(conn, queue, spawned["task_id"])
        assert task["state"] == "sleeping"

    # Emit event once
    payload: JsonObject = {"data": "broadcast"}
    client.emit_event(event_name, payload)

    # All tasks should resume and complete
    client.work_batch("worker1", 60, 10)

    for i, spawned in enumerate(tasks):
        task = _get_task(conn, queue, spawned["task_id"])
        assert task["state"] == "completed"
        assert task["completed_payload"] == {"taskNum": i + 1, "received": payload}


def test_await_event_timeout_is_durable_across_retry(conn, queue_name):
    queue = queue_name("timeout_durable")
    client = Absurd(conn, queue_name=queue)
    client.create_queue()

    event_name = f"timeout_durable_{queue}"
    base_time = datetime(2024, 5, 2, 11, 0, 0, tzinfo=timezone.utc)
    _set_fake_now(conn, base_time)
    calls = 0

    @client.register_task("timeout-durable", default_max_attempts=2)
    def timeout_durable_task(params, ctx):
        nonlocal calls
        calls += 1
        try:
            ctx.await_event(event_name, step_name="wait", timeout=10)
            return {"stage": "unexpected"}
        except TimeoutError:
            if ctx.attempt == 1:
                raise RuntimeError("retry the recorded timeout")
            return {"stage": "resumed", "payload": None}

    spawned = client.spawn("timeout-durable", None)
    client.work_batch("worker-timeout", 60, 1)
    assert calls == 1

    _set_fake_now(conn, base_time + timedelta(seconds=15))
    client.work_batch("worker-timeout", 60, 1)
    assert calls == 2
    client.work_batch("worker-timeout", 60, 1)
    assert calls == 3

    wait_count = conn.execute(
        sql.SQL("SELECT COUNT(*) FROM absurd.{table}").format(
            table=sql.Identifier(f"w_{queue}")
        )
    ).fetchone()[0]
    assert wait_count == 0
    assert _get_task(conn, queue, spawned["task_id"]) == {
        "state": "completed",
        "completed_payload": {"stage": "resumed", "payload": None},
    }


def test_await_event_json_null_is_a_payload(conn, queue_name):
    queue = queue_name("json_null")
    client = Absurd(conn, queue_name=queue)
    client.create_queue()
    event_name = f"json_null_{queue}"

    @client.register_task("json-null-waiter")
    def json_null_waiter(params, ctx):
        payload = ctx.await_event(event_name, step_name="wait", timeout=10)
        return {"payload": payload, "received": True}

    spawned = client.spawn("json-null-waiter", None)
    client.work_batch("worker", 60, 1)
    client.emit_event(event_name, None)
    client.work_batch("worker", 60, 1)

    assert _get_task(conn, queue, spawned["task_id"]) == {
        "state": "completed",
        "completed_payload": {"payload": None, "received": True},
    }
