package absurd

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func openTestClient(t *testing.T) (*Client, string) {
	t.Helper()
	dsn := os.Getenv("ABSURD_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("ABSURD_TEST_DATABASE_URL is not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx := context.Background()
	var installed bool
	if err := db.QueryRowContext(ctx, `SELECT to_regnamespace('absurd') IS NOT NULL`).Scan(&installed); err != nil {
		t.Fatal(err)
	}
	if !installed {
		script, err := os.ReadFile(filepath.Join("..", "..", "..", "sql", "absurd.sql"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, string(script)); err != nil {
			t.Fatal(err)
		}
	}
	queue := fmt.Sprintf("q%d", time.Now().UnixNano())
	client, err := New(Options{DB: db, QueueName: queue})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.CreateQueue(ctx, queue); err != nil {
		t.Fatal(err)
	}
	return client, queue
}

type payload struct {
	Value int `json:"value"`
}

var errFirstAttempt = errors.New("fail the first attempt to force a replay")

func registerAnyEventWaiter(client *Client, timeout time.Duration) {
	client.MustRegister(Task("waiter", func(ctx context.Context, _ struct{}) (*AwaitedEvent[payload], error) {
		event, err := AwaitAnyEvent[payload](ctx, []string{"a", "b"}, AwaitEventOptions{Timeout: timeout})
		if err != nil {
			return nil, err
		}
		if MustTaskContext(ctx).Attempt() == 1 {
			return nil, errFirstAttempt
		}
		return event, nil
	}))
}

func spawnWaiter(t *testing.T, client *Client) string {
	t.Helper()
	spawned, err := client.Spawn(context.Background(), "waiter", struct{}{}, SpawnOptions{MaxAttempts: 2})
	if err != nil {
		t.Fatal(err)
	}
	return spawned.TaskID
}

func work(t *testing.T, client *Client) {
	t.Helper()
	if err := client.WorkBatch(context.Background(), WorkBatchOptions{BatchSize: 1}); err != nil {
		t.Fatal(err)
	}
}

func taskResult(t *testing.T, client *Client, queue, taskID string) *TaskResultSnapshot {
	t.Helper()
	snapshot, err := client.FetchTaskResult(context.Background(), queue, taskID)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func completedEvent(t *testing.T, client *Client, queue, taskID string) *AwaitedEvent[payload] {
	t.Helper()
	snapshot := taskResult(t, client, queue, taskID)
	if snapshot == nil || snapshot.State != TaskResultState("completed") {
		t.Fatalf("task is not completed: %+v", snapshot)
	}
	var event *AwaitedEvent[payload]
	if err := snapshot.DecodeResult(&event); err != nil {
		t.Fatal(err)
	}
	return event
}

func emit(t *testing.T, client *Client, queue, name string, value int) {
	t.Helper()
	if err := client.EmitEvent(context.Background(), queue, name, payload{Value: value}); err != nil {
		t.Fatal(err)
	}
}

func TestAwaitAnyEventWakesOnFirstEmittedEvent(t *testing.T) {
	client, queue := openTestClient(t)
	registerAnyEventWaiter(client, 0)
	taskID := spawnWaiter(t, client)

	work(t, client)
	if snapshot := taskResult(t, client, queue, taskID); snapshot.IsTerminal() {
		t.Fatalf("task must sleep until an event is emitted: %+v", snapshot)
	}

	emit(t, client, queue, "b", 2)
	work(t, client)
	emit(t, client, queue, "a", 1)
	work(t, client)

	event := completedEvent(t, client, queue, taskID)
	if event == nil || event.Name != "b" || event.Payload.Value != 2 {
		t.Fatalf("AwaitAnyEvent replayed %+v, want event b with value 2", event)
	}
}

func TestAwaitAnyEventReturnsEventEmittedBeforeTheWait(t *testing.T) {
	client, queue := openTestClient(t)
	registerAnyEventWaiter(client, 0)
	emit(t, client, queue, "a", 1)
	taskID := spawnWaiter(t, client)

	work(t, client)
	work(t, client)

	event := completedEvent(t, client, queue, taskID)
	if event == nil || event.Name != "a" || event.Payload.Value != 1 {
		t.Fatalf("AwaitAnyEvent returned %+v, want event a with value 1", event)
	}
}

func TestAwaitAnyEventTimeoutReturnsNilDurably(t *testing.T) {
	client, queue := openTestClient(t)
	registerAnyEventWaiter(client, time.Second)
	taskID := spawnWaiter(t, client)

	work(t, client)
	time.Sleep(1500 * time.Millisecond)
	work(t, client)

	var status string
	var state json.RawMessage
	err := client.db.QueryRowContext(context.Background(),
		fmt.Sprintf(`SELECT status, state FROM absurd.c_%s WHERE task_id = $1`, queue), taskID,
	).Scan(&status, &state)
	if err != nil {
		t.Fatal(err)
	}
	var checkpoint awaitedEventCheckpoint
	if err := json.Unmarshal(state, &checkpoint); err != nil {
		t.Fatal(err)
	}
	if status != "committed" || checkpoint.EventName != nil || string(checkpoint.Payload) != "null" {
		t.Fatalf("checkpoint = %s %s, want a committed checkpoint without an event", status, state)
	}

	emit(t, client, queue, "a", 1)
	work(t, client)

	if event := completedEvent(t, client, queue, taskID); event != nil {
		t.Fatalf("AwaitAnyEvent replayed %+v after a timeout, want nil", event)
	}
}

func TestAwaitAnyEventStepNameMatchesOtherSDKs(t *testing.T) {
	got := awaitAnyEventStepName([]string{"b", "a", "b"})
	want := "$awaitAnyEvent:59b271ae1bbcb1d31d41929817f4b16fb439eb4f31520b5ad1d5ce98920a7138"
	if got != want {
		t.Fatalf("awaitAnyEventStepName = %q, want %q", got, want)
	}
}
