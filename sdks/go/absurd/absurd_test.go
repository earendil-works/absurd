package absurd

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestClientTasks(t *testing.T) {
	client, err := New(Options{DB: &sql.DB{}, QueueName: "main"})
	if err != nil {
		t.Fatal(err)
	}
	if tasks := client.Tasks(); len(tasks) != 0 {
		t.Fatalf("expected no registered tasks, got %v", tasks)
	}

	handler := func(context.Context, string) (string, error) { return "", nil }
	client.MustRegister(Task("sync", handler))
	client.MustRegister(Task("email", handler, TaskOptions{QueueName: "notifications"}))

	want := []RegisteredTask{
		{Name: "email", Queue: "notifications"},
		{Name: "sync", Queue: "main"},
	}
	got := client.Tasks()
	if !slices.Equal(got, want) {
		t.Fatalf("Tasks() = %v, want %v", got, want)
	}

	got[0].Queue = "changed"
	if tasks := client.Tasks(); !slices.Equal(tasks, want) {
		t.Fatalf("mutating the snapshot changed registrations: %v", tasks)
	}
}

type fakeSQLStateError struct {
	state string
}

func (e *fakeSQLStateError) Error() string    { return "fake sql state error" }
func (e *fakeSQLStateError) SQLState() string { return e.state }

func TestDurationSecondsRoundsPositiveTimeoutsUp(t *testing.T) {
	for _, test := range []struct {
		duration time.Duration
		want     int
	}{
		{duration: time.Nanosecond, want: 1},
		{duration: 500 * time.Millisecond, want: 1},
		{duration: time.Second, want: 1},
		{duration: 1500 * time.Millisecond, want: 2},
	} {
		if got := durationSeconds(test.duration); got != test.want {
			t.Errorf("durationSeconds(%s) = %d, want %d", test.duration, got, test.want)
		}
	}
}

func TestMapTaskStateError(t *testing.T) {
	cancelled := mapTaskStateError(fmt.Errorf("wrapped: %w", &fakeSQLStateError{state: "AB001"}))
	if cancelled != errCancelled {
		t.Fatalf("expected errCancelled, got %v", cancelled)
	}

	failed := mapTaskStateError(fmt.Errorf("wrapped: %w", &fakeSQLStateError{state: "AB002"}))
	if failed != errFailedRun {
		t.Fatalf("expected errFailedRun, got %v", failed)
	}

	original := fmt.Errorf("wrapped: %w", &fakeSQLStateError{state: "23505"})
	mapped := mapTaskStateError(original)
	if mapped != original {
		t.Fatalf("expected original error to be preserved, got %v", mapped)
	}
}

func TestSwallowTerminalTaskStateError(t *testing.T) {
	if err := swallowTerminalTaskStateError(errCancelled); err != nil {
		t.Fatalf("expected cancelled error to be swallowed, got %v", err)
	}

	if err := swallowTerminalTaskStateError(errFailedRun); err != nil {
		t.Fatalf("expected failed-run error to be swallowed, got %v", err)
	}

	original := fmt.Errorf("boom")
	if err := swallowTerminalTaskStateError(original); err != original {
		t.Fatalf("expected original error to be preserved, got %v", err)
	}
}
