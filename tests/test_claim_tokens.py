from datetime import datetime, timedelta, timezone

import psycopg
import pytest


def _claim(conn, fenced):
    if fenced:
        return conn.execute(
            "select run_id, claim_token from absurd.claim_task_with_token('claims', 'same')"
        ).fetchone()
    return conn.execute(
        "select run_id, null from absurd.claim_task('claims', 'same')"
    ).fetchone()


@pytest.mark.parametrize("storage", ["unpartitioned", "partitioned"])
@pytest.mark.parametrize("first,second", [(True, True), (True, False), (False, True)])
def test_resume_fences_previous_claim(client, storage, first, second):
    conn = client.conn
    client.create_queue("claims", storage)
    task = client.spawn_task("claims", "task")
    run, token = _claim(conn, first)
    assert (token is not None) == first
    conn.execute(
        "select absurd.schedule_run('claims', %s, absurd.current_time(), %s)",
        (run, token),
    )
    resumed, current = _claim(conn, second)
    assert resumed == run
    assert (current is not None) == second
    assert current != token

    # An old process may still have the same worker ID and run ID. Exercise
    # the actual legacy signatures as well as a mismatched non-null token.
    for call, args in [
        ("complete_run('claims', %s, '42'", (run,)),
        ("fail_run('claims', %s, '{}', null", (run,)),
        ("extend_claim('claims', %s, 120", (run,)),
        ("schedule_run('claims', %s, now()", (run,)),
        (
            "set_task_checkpoint_state('claims', %s, 'step', '42', %s, 60",
            (task.task_id, run),
        ),
        (
            "await_event('claims', %s, %s, 'wait', 'event', null",
            (task.task_id, run),
        ),
    ]:
        if first:
            call += ", %s"
            args += (token,)
        with pytest.raises(psycopg.Error) as exc, conn.transaction():
            conn.execute("select * from absurd." + call + ")", args)
        assert exc.value.sqlstate == "AB004"

    assert client.get_run("claims", run)["state"] == "running"
    assert conn.execute("select count(*) from absurd.c_claims").fetchone() == (0,)
    assert conn.execute("select count(*) from absurd.e_claims").fetchone() == (0,)
    conn.execute("select absurd.complete_run('claims', %s, '1', %s)", (run, current))


def test_expiration_is_not_revocation_until_sweep(client):
    client.create_queue("claims")
    conn = client.conn
    now = datetime(2025, 1, 1, tzinfo=timezone.utc)
    client.set_fake_now(now)
    for _ in range(2):
        client.spawn_task("claims", "task", options={"max_attempts": 2})
    claims = conn.execute(
        "select run_id, claim_token from absurd.claim_task_with_token('claims', 'worker', 1, 2)"
    ).fetchall()
    (first, token), (second, other) = claims
    assert token and other and token != other

    client.set_fake_now(now + timedelta(seconds=2))
    conn.execute("select absurd.extend_claim('claims', %s, 60, %s)", (first, token))
    # A legacy worker must still be able to sweep a token-aware worker.
    retry, _ = _claim(conn, False)
    assert retry != second
    assert client.get_run("claims", second)["state"] == "failed"
    conn.execute("select absurd.complete_run('claims', %s, '1', %s)", (first, token))


def test_event_resume_rotates_even_without_a_timeout(client):
    client.create_queue("claims")
    conn = client.conn
    task = client.spawn_task("claims", "task")
    run, token = conn.execute(
        "select run_id, claim_token from absurd.claim_task_with_token('claims', 'worker', 0)"
    ).fetchone()
    assert token is not None
    assert conn.execute(
        "select * from absurd.await_event('claims', %s, %s, 'step', 'ready', null, %s)",
        (task.task_id, run, token),
    ).fetchone() == (True, None)
    with pytest.raises(psycopg.Error) as exc, conn.transaction():
        conn.execute("select absurd.complete_run('claims', %s, '1', %s)", (run, token))
    assert exc.value.sqlstate == "AB004"
    client.emit_event("claims", "ready", 42)
    resumed, current = _claim(conn, True)
    assert resumed == run and current and current != token
    # Even an already-recorded payload cannot bypass the claim fence.
    with pytest.raises(psycopg.Error) as exc, conn.transaction():
        conn.execute(
            "select * from absurd.await_event_with_resolution('claims', %s, %s, 'step', 'ready', null, %s)",
            (task.task_id, run, token),
        )
    assert exc.value.sqlstate == "AB004"
    assert conn.execute(
        "select * from absurd.await_event('claims', %s, %s, 'step', 'ready', null, %s)",
        (task.task_id, run, current),
    ).fetchone() == (False, 42)
