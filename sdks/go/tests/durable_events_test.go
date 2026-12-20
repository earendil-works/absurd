package absurdtest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/earendil-works/absurd/sdks/go/absurd"
)

func TestAwaitEventJSONNullIsPayload(t *testing.T) {
	queue := randomQueueName("go_json_null_event")
	client := newTestClient(t, queue)
	client.MustRegister(absurd.Task("wait-for-null", func(ctx context.Context, params map[string]any) (map[string]any, error) {
		payload, err := absurd.AwaitEvent[any](ctx, "null-event", absurd.AwaitEventOptions{StepName: "wait", Timeout: 10 * time.Second})
		if err != nil {
			return nil, err
		}
		return map[string]any{"payload": payload, "received": true}, nil
	}))

	spawned, err := client.Spawn(context.Background(), "wait-for-null", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.WorkBatch(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := client.EmitEvent(context.Background(), queue, "null-event", nil); err != nil {
		t.Fatal(err)
	}
	if err := client.WorkBatch(context.Background()); err != nil {
		t.Fatal(err)
	}

	snapshot, err := client.AwaitTaskResult(context.Background(), queue, spawned.TaskID, absurd.AwaitTaskResultOptions{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	var result map[string]any
	if err := snapshot.DecodeResult(&result); err != nil {
		t.Fatal(err)
	}
	if result["received"] != true || result["payload"] != nil {
		t.Fatalf("JSON null was not preserved as a payload: %#v", result)
	}
}

func TestAwaitEventTimeoutSurvivesRetry(t *testing.T) {
	queue := randomQueueName("go_durable_timeout")
	db := setupTestDatabase(t)
	oldMax := db.Stats().MaxOpenConnections
	db.SetMaxOpenConns(1)
	defer db.SetMaxOpenConns(oldMax)
	client := newTestClient(t, queue)
	base := time.Date(2024, 10, 1, 12, 0, 0, 0, time.UTC)
	setFakeNow(t, db, &base)
	defer setFakeNow(t, db, nil)

	calls := 0
	client.MustRegister(absurd.Task("timeout-retry", func(ctx context.Context, params map[string]any) (map[string]any, error) {
		calls++
		_, err := absurd.AwaitEvent[any](ctx, "never", absurd.AwaitEventOptions{StepName: "wait", Timeout: 10 * time.Second})
		if err == nil {
			return map[string]any{"unexpected": true}, nil
		}
		var timeoutErr *absurd.TimeoutError
		if !errors.As(err, &timeoutErr) {
			return nil, err
		}
		if absurd.MustTaskContext(ctx).Attempt() == 1 {
			return nil, errors.New("retry recorded timeout")
		}
		return map[string]any{"timed_out": true}, nil
	}, absurd.TaskOptions{DefaultMaxAttempts: 2}))

	spawned, err := client.Spawn(context.Background(), "timeout-retry", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.WorkBatch(context.Background()); err != nil {
		t.Fatal(err)
	}
	later := base.Add(15 * time.Second)
	setFakeNow(t, db, &later)
	if err := client.WorkBatch(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := client.WorkBatch(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls != 3 {
		t.Fatalf("handler calls = %d, want 3", calls)
	}

	snapshot, err := client.AwaitTaskResult(context.Background(), queue, spawned.TaskID, absurd.AwaitTaskResultOptions{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	var result map[string]bool
	if err := snapshot.DecodeResult(&result); err != nil {
		t.Fatal(err)
	}
	if !result["timed_out"] {
		t.Fatalf("unexpected result: %#v", result)
	}
}

func TestRecordedTimeoutSurvivesUnreadClaimExpiryAndLateEmit(t *testing.T) {
	queue := randomQueueName("go_unread_claim_expiry")
	client := newTestClient(t, queue)
	db := setupTestDatabase(t)
	client.MustRegister(absurd.Task("crash-after-timeout", func(ctx context.Context, params map[string]any) (map[string]bool, error) {
		_, err := absurd.AwaitEvent[any](ctx, "event", absurd.AwaitEventOptions{StepName: "wait", Timeout: time.Hour})
		var timeoutErr *absurd.TimeoutError
		if errors.As(err, &timeoutErr) {
			return map[string]bool{"timed_out": true}, nil
		}
		if err != nil {
			return nil, err
		}
		return map[string]bool{"timed_out": false}, nil
	}, absurd.TaskOptions{DefaultMaxAttempts: 2}))

	spawned, err := client.Spawn(context.Background(), "crash-after-timeout", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.WorkBatch(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Make the original wait due, then resume it directly without running the
	// handler. The claim records the timeout and then simulates a crash.
	if _, err := db.Exec(fmt.Sprintf(`update absurd.c_%s set timeout_at = absurd.current_time() - interval '1 second' where task_id = $1`, queue), spawned.TaskID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(fmt.Sprintf(`update absurd.r_%s set available_at = absurd.current_time() - interval '1 second' where run_id = $1`, queue), spawned.RunID); err != nil {
		t.Fatal(err)
	}
	var resumedRun, token string
	if err := db.QueryRow(fmt.Sprintf(`select run_id, claim_token from absurd.claim_task_with_token('%s', 'crash-worker', 60, 1)`, queue)).Scan(&resumedRun, &token); err != nil {
		t.Fatal(err)
	}
	if resumedRun != spawned.RunID || token == "" {
		t.Fatalf("unexpected resumed claim: run=%s token=%q", resumedRun, token)
	}
	if err := client.EmitEvent(context.Background(), queue, "event", map[string]any{"late": true}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(fmt.Sprintf(`update absurd.r_%s set claim_expires_at = absurd.current_time() - interval '1 second' where run_id = $1`, queue), resumedRun); err != nil {
		t.Fatal(err)
	}

	// The expiry sweep retries the unread claim. The new handler must observe
	// the original timeout, not the late payload or a fresh one-hour wait.
	if err := client.WorkBatch(context.Background(), absurd.WorkBatchOptions{WorkerID: "retry-worker"}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := client.AwaitTaskResult(context.Background(), queue, spawned.TaskID, absurd.AwaitTaskResultOptions{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	var result map[string]bool
	if err := snapshot.DecodeResult(&result); err != nil {
		t.Fatal(err)
	}
	if !result["timed_out"] {
		t.Fatalf("late emit or retry changed the recorded timeout: %#v", result)
	}
}

func TestAwaitTaskResultReturnsCancellationAndClaimExpiry(t *testing.T) {
	t.Run("cancelled", func(t *testing.T) {
		queue := randomQueueName("go_result_cancelled")
		client := newTestClient(t, queue)
		client.MustRegister(absurd.Task("pending", func(ctx context.Context, params map[string]any) (map[string]any, error) {
			return map[string]any{"ok": true}, nil
		}))
		spawned, err := client.Spawn(context.Background(), "pending", nil)
		if err != nil {
			t.Fatal(err)
		}
		type response struct {
			snapshot absurd.TaskResultSnapshot
			err      error
		}
		done := make(chan response, 1)
		go func() {
			snapshot, err := client.AwaitTaskResult(context.Background(), queue, spawned.TaskID, absurd.AwaitTaskResultOptions{Timeout: 2 * time.Second})
			done <- response{snapshot: snapshot, err: err}
		}()
		time.Sleep(100 * time.Millisecond)
		if err := client.CancelTask(context.Background(), queue, spawned.TaskID); err != nil {
			t.Fatal(err)
		}
		select {
		case result := <-done:
			if result.err != nil || result.snapshot.State != absurd.TaskCancelled {
				t.Fatalf("unexpected cancellation wait result: %+v", result)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("cancelled task left result waiter suspended")
		}
	})

	t.Run("claim expiry", func(t *testing.T) {
		queue := randomQueueName("go_result_claim_expiry")
		client := newTestClient(t, queue)
		db := setupTestDatabase(t)
		client.MustRegister(absurd.Task("pending", func(ctx context.Context, params map[string]any) (map[string]any, error) {
			return map[string]any{"ok": true}, nil
		}, absurd.TaskOptions{DefaultMaxAttempts: 1}))
		spawned, err := client.Spawn(context.Background(), "pending", nil)
		if err != nil {
			t.Fatal(err)
		}
		var runID, token string
		if err := db.QueryRow(fmt.Sprintf(`select run_id, claim_token from absurd.claim_task_with_token('%s', 'short', 1, 1)`, queue)).Scan(&runID, &token); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(fmt.Sprintf(`update absurd.r_%s set claim_expires_at = absurd.current_time() - interval '1 second' where run_id = $1`, queue), runID); err != nil {
			t.Fatal(err)
		}

		done := make(chan absurd.TaskResultSnapshot, 1)
		go func() {
			snapshot, err := client.AwaitTaskResult(context.Background(), queue, spawned.TaskID, absurd.AwaitTaskResultOptions{Timeout: 2 * time.Second})
			if err != nil {
				t.Errorf("AwaitTaskResult: %v", err)
				return
			}
			done <- snapshot
		}()
		time.Sleep(100 * time.Millisecond)
		if err := client.WorkBatch(context.Background(), absurd.WorkBatchOptions{WorkerID: "sweeper"}); err != nil {
			t.Fatal(err)
		}
		select {
		case snapshot := <-done:
			if snapshot.State != absurd.TaskFailed {
				t.Fatalf("state = %s, want failed", snapshot.State)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("claim expiry left result waiter suspended")
		}
	})
}
