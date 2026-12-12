package server

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"

	"habitat/internal/config"
)

// The integration tests run the API against a real Postgres with the Absurd
// schema.  Point HABITAT_TEST_DB_URL at a server where the user may create
// databases, for example:
//
//	HABITAT_TEST_DB_URL=postgres://postgres@localhost:5432/postgres?sslmode=disable go test ./...
//
// Each run creates and drops its own database.
func newIntegrationServer(t *testing.T) (*Server, *sql.DB) {
	t.Helper()
	adminURL := os.Getenv("HABITAT_TEST_DB_URL")
	if adminURL == "" {
		t.Skip("HABITAT_TEST_DB_URL not set")
	}

	admin, err := sql.Open("postgres", adminURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })

	dbName := fmt.Sprintf("habitat_it_%d_%d", os.Getpid(), time.Now().UnixNano())
	if _, err := admin.Exec("CREATE DATABASE " + pq.QuoteIdentifier(dbName)); err != nil {
		t.Fatalf("create database: %v", err)
	}
	u, err := url.Parse(adminURL)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + dbName
	db, err := sql.Open("postgres", u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db.Close()
		_, _ = admin.Exec("DROP DATABASE IF EXISTS " + pq.QuoteIdentifier(dbName) + " WITH (FORCE)")
	})

	_, file, _, _ := runtime.Caller(0)
	schema, err := os.ReadFile(filepath.Join(filepath.Dir(file), "..", "..", "..", "sql", "absurd.sql"))
	if err != nil {
		t.Fatalf("read schema: %v", err)
	}
	if _, err := db.Exec(string(schema)); err != nil {
		t.Fatalf("load schema: %v", err)
	}

	srv, err := New(config.Config{MaxDBConns: 4}, db)
	if err != nil {
		t.Fatal(err)
	}
	return srv, db
}

func mustExec(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.Exec(query, args...); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

func spawn(t *testing.T, db *sql.DB, queue, name, params string) (taskID, runID string) {
	t.Helper()
	err := db.QueryRow(`SELECT task_id::text, run_id::text FROM absurd.spawn_task($1, $2, $3::jsonb, '{"max_attempts": 2}')`,
		queue, name, params).Scan(&taskID, &runID)
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}
	return taskID, runID
}

func apiGet(t *testing.T, srv *Server, path string, into any) int {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	resp := httptest.NewRecorder()
	srv.mux.ServeHTTP(resp, req)
	if into != nil && resp.Code == http.StatusOK {
		if err := json.Unmarshal(resp.Body.Bytes(), into); err != nil {
			t.Fatalf("decode %s: %v (%s)", path, err, resp.Body.String())
		}
	}
	return resp.Code
}

func apiPost(t *testing.T, srv *Server, path string, body any, into any) int {
	t.Helper()
	data, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(data))
	resp := httptest.NewRecorder()
	srv.mux.ServeHTTP(resp, req)
	if into != nil && resp.Code == http.StatusOK {
		if err := json.Unmarshal(resp.Body.Bytes(), into); err != nil {
			t.Fatalf("decode %s: %v", path, err)
		}
	}
	return resp.Code
}

func TestIntegrationDashboard(t *testing.T) {
	srv, db := newIntegrationServer(t)

	mustExec(t, db, `SELECT absurd.create_queue('alpha')`)
	mustExec(t, db, `SELECT absurd.create_queue('beta')`)

	var alphaTasks []string
	for i := 0; i < 25; i++ {
		id, _ := spawn(t, db, "alpha", fmt.Sprintf("job-%d", i%3), fmt.Sprintf(`{"customer": "cust-%03d"}`, i))
		alphaTasks = append(alphaTasks, id)
	}
	for i := 0; i < 10; i++ {
		spawn(t, db, "beta", "mail", fmt.Sprintf(`{"to": "user%d@example.com"}`, i))
	}

	// Claim five alpha tasks: complete two, fail two (one gets retried,
	// one exhausts max_attempts after a second failure), and park one on
	// an event.
	rows, err := db.Query(`SELECT run_id::text, task_id::text FROM absurd.claim_task('alpha', 'worker-1', 60, 5)`)
	if err != nil {
		t.Fatal(err)
	}
	type claim struct{ run, task string }
	var claims []claim
	for rows.Next() {
		var c claim
		if err := rows.Scan(&c.run, &c.task); err != nil {
			t.Fatal(err)
		}
		claims = append(claims, c)
	}
	rows.Close()
	if len(claims) != 5 {
		t.Fatalf("claimed %d", len(claims))
	}
	mustExec(t, db, `SELECT absurd.complete_run('alpha', $1, '{"ok": true}')`, claims[0].run)
	mustExec(t, db, `SELECT absurd.complete_run('alpha', $1, '{"ok": true}')`, claims[1].run)
	failure := `{"name": "Error", "message": "needle in the stack", "stack": "Error: needle in the stack\n  at work"}`
	mustExec(t, db, `SELECT absurd.fail_run('alpha', $1, $2::jsonb, null)`, claims[2].run, failure)
	mustExec(t, db, `SELECT absurd.fail_run('alpha', $1, $2::jsonb, null)`, claims[3].run, failure)
	mustExec(t, db, `SELECT absurd.set_task_checkpoint_state('alpha', $1, 'step-1', '{"n": 1}', $2)`, claims[4].task, claims[4].run)
	mustExec(t, db, `SELECT * FROM absurd.await_event('alpha', $1, $2, 'wait', 'order.42', null)`, claims[4].task, claims[4].run)
	mustExec(t, db, `SELECT absurd.emit_event('beta', 'hello', '{"x": 1}')`)

	t.Run("queues", func(t *testing.T) {
		var resp struct{ Queues []QueueStats }
		if code := apiGet(t, srv, "/api/queues", &resp); code != 200 {
			t.Fatalf("status %d", code)
		}
		if len(resp.Queues) != 2 {
			t.Fatalf("queues = %d", len(resp.Queues))
		}
		alpha := resp.Queues[0]
		if alpha.Name != "alpha" || alpha.Total != 25 || alpha.Completed != 2 || alpha.Sleeping != 1 || !alpha.CountsExact {
			t.Fatalf("alpha stats: %+v", alpha)
		}
		if alpha.Activity == nil || alpha.Activity.Created < 25 {
			t.Fatalf("alpha activity: %+v", alpha.Activity)
		}
	})

	t.Run("pagination", func(t *testing.T) {
		seen := map[string]bool{}
		cursor := ""
		pages := 0
		for {
			var page TaskListResponse
			path := "/api/tasks?limit=8"
			if cursor != "" {
				path += "&cursor=" + cursor
			}
			if code := apiGet(t, srv, path, &page); code != 200 {
				t.Fatalf("status %d", code)
			}
			pages++
			for i, item := range page.Items {
				if seen[item.RunID] {
					t.Fatalf("duplicate run %s", item.RunID)
				}
				seen[item.RunID] = true
				if i > 0 && item.RunID > page.Items[i-1].RunID {
					t.Fatalf("page not sorted")
				}
			}
			if !page.HasOlder {
				break
			}
			cursor = page.OlderThan
		}
		// 35 spawned runs plus the retry run of the first failure.
		if len(seen) != 37 || pages != 5 {
			t.Fatalf("saw %d runs in %d pages", len(seen), pages)
		}
	})

	t.Run("filters", func(t *testing.T) {
		var page TaskListResponse
		_ = alphaTasks
		apiGet(t, srv, "/api/tasks?status=failed", &page)
		if len(page.Items) != 2 {
			t.Fatalf("failed runs = %d", len(page.Items))
		}
		apiGet(t, srv, "/api/tasks?status=failed&failedRunScope=terminal", &page)
		if len(page.Items) != 0 {
			// max_attempts is 2: both failures were first attempts.
			t.Fatalf("terminal failed runs = %d", len(page.Items))
		}
		apiGet(t, srv, "/api/tasks?queue=beta&taskName=mail", &page)
		if len(page.Items) != 10 {
			t.Fatalf("beta mail runs = %d", len(page.Items))
		}
		apiGet(t, srv, "/api/tasks?q=cust-007", &page)
		if len(page.Items) != 1 || page.Items[0].MatchField != "params" || !strings.Contains(page.Items[0].Match, "cust-007") {
			t.Fatalf("param search: %+v", page.Items)
		}
		apiGet(t, srv, "/api/tasks?q=NEEDLE", &page)
		if len(page.Items) != 2 || page.Items[0].MatchField != "failure" {
			t.Fatalf("failure search: %+v", page.Items)
		}
		page = TaskListResponse{}
		apiGet(t, srv, "/api/tasks?q="+claims[3].task, &page)
		if page.SearchMode != "id" || len(page.Items) != 2 || page.Items[0].Attempt != 2 {
			t.Fatalf("id search should find both runs: %+v", page)
		}
		future := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
		apiGet(t, srv, "/api/tasks?after="+future, &page)
		if len(page.Items) != 0 {
			t.Fatalf("future range returned %d", len(page.Items))
		}
	})

	t.Run("task detail", func(t *testing.T) {
		var detail TaskDetail
		if code := apiGet(t, srv, "/api/tasks/"+claims[4].task, &detail); code != 200 {
			t.Fatalf("status %d", code)
		}
		if detail.Task.Status != "sleeping" || len(detail.Checkpoints) != 1 || len(detail.Waits) != 1 || detail.Waits[0].EventName != "order.42" {
			t.Fatalf("detail: %+v", detail)
		}
		if detail.Runs[0].AvailableAt != nil {
			t.Fatalf("waits without timeout must not report a wake time")
		}
		var run RunDetail
		if code := apiGet(t, srv, "/api/runs/"+claims[2].run+"?queue=alpha", &run); code != 200 {
			t.Fatalf("run status %d", code)
		}
		if run.Run.Status != "failed" || !strings.Contains(string(run.Run.FailureReason), "needle") {
			t.Fatalf("run: %+v", run.Run)
		}
		var lookup struct{ Matches []locatedID }
		apiGet(t, srv, "/api/lookup?id="+claims[2].run, &lookup)
		if len(lookup.Matches) != 1 || lookup.Matches[0].Kind != "run" || lookup.Matches[0].QueueName != "alpha" {
			t.Fatalf("lookup: %+v", lookup)
		}
		if code := apiGet(t, srv, "/api/tasks/00000000-0000-7000-8000-000000000000", nil); code != 404 {
			t.Fatalf("missing task status %d", code)
		}
	})

	t.Run("events", func(t *testing.T) {
		var list EventListResponse
		apiGet(t, srv, "/api/events", &list)
		if len(list.Items) != 1 || list.Items[0].EventName != "hello" {
			t.Fatalf("events: %+v", list)
		}
		var awaited EventListResponse
		apiGet(t, srv, "/api/events?state=awaited", &awaited)
		if len(awaited.Items) != 1 || awaited.Items[0].EventName != "order.42" || awaited.Items[0].Waiting != 1 ||
			awaited.Items[0].AwaitedSince == nil || time.Since(*awaited.Items[0].AwaitedSince) > time.Hour {
			t.Fatalf("awaited events: %+v", awaited)
		}
		var ev EventDetail
		apiGet(t, srv, "/api/event?queue=alpha&name=order.42", &ev)
		if ev.Emitted || len(ev.Waiters) != 1 || ev.Waiters[0].TaskID != claims[4].task {
			t.Fatalf("event detail: %+v", ev)
		}
	})

	t.Run("actions", func(t *testing.T) {
		if code := apiPost(t, srv, "/api/tasks/cancel", map[string]string{"taskId": claims[4].task, "queueName": "alpha"}, nil); code != 200 {
			t.Fatalf("cancel status %d", code)
		}
		var detail TaskDetail
		apiGet(t, srv, "/api/tasks/"+claims[4].task+"?queue=alpha", &detail)
		if detail.Task.Status != "cancelled" {
			t.Fatalf("status after cancel: %s", detail.Task.Status)
		}
		// Only failed tasks can be retried.
		if code := apiPost(t, srv, "/api/tasks/retry", map[string]any{"taskId": claims[4].task, "queueName": "alpha"}, nil); code != 400 {
			t.Fatalf("retry of cancelled task: %d", code)
		}

		// Fail the second attempt of claims[3]'s task, exhausting it.
		var runID string
		if err := db.QueryRow(`SELECT run_id::text FROM absurd.r_alpha WHERE task_id = $1 AND state = 'pending'`, claims[3].task).Scan(&runID); err != nil {
			t.Fatal(err)
		}
		mustExec(t, db, `UPDATE absurd.r_alpha SET available_at = now() - interval '1 second' WHERE run_id = $1`, runID)
		var claimed int
		db.QueryRow(`SELECT count(*) FROM absurd.claim_task('alpha', 'worker-2', 60, 50) WHERE run_id = $1`, runID).Scan(&claimed)
		mustExec(t, db, `SELECT absurd.fail_run('alpha', $1, '{"message": "again"}'::jsonb, null)`, runID)

		var page TaskListResponse
		apiGet(t, srv, "/api/tasks?status=failed&failedRunScope=terminal", &page)
		if len(page.Items) != 1 || page.Items[0].TaskID != claims[3].task {
			t.Fatalf("terminal failures: %+v", page.Items)
		}

		var retried retryTaskResponse
		code := apiPost(t, srv, "/api/tasks/retry", map[string]any{"taskId": claims[3].task, "queueName": "alpha", "extraAttempts": 1}, &retried)
		if code != 200 || retried.Created || retried.Attempt != 3 {
			t.Fatalf("retry: %d %+v", code, retried)
		}
	})
}
