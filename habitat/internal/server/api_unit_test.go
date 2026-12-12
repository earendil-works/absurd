package server

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestUUIDV7FloorRoundTrip(t *testing.T) {
	ts := time.Date(2026, 3, 4, 5, 6, 7, 891_000_000, time.UTC)
	floor := uuidV7Floor(ts)
	if len(floor) != 36 || !strings.HasSuffix(floor, "-0000-0000-000000000000") {
		t.Fatalf("unexpected floor %q", floor)
	}
	back := uuidV7Time(floor)
	if back == nil || !back.Equal(ts) {
		t.Fatalf("round trip = %v, want %v", back, ts)
	}
	// IDs created in the same millisecond sort after the floor, and IDs
	// of the previous millisecond before it.
	sameMs := floor[:14] + "7fff-bfff-ffffffffffff"
	prevMs := uuidV7Floor(ts.Add(-time.Millisecond))[:14] + "7fff-bfff-ffffffffffff"
	if !(prevMs < floor && floor < sameMs) {
		t.Fatalf("ordering broken: %q %q %q", prevMs, floor, sameMs)
	}
}

func TestScanBudgetShrinksWithQueueCount(t *testing.T) {
	if got := scanBudgetFor(1); got != maxScanBudget {
		t.Fatalf("1 queue: %d", got)
	}
	if got := scanBudgetFor(20); got != totalScanBudget/20 {
		t.Fatalf("20 queues: %d", got)
	}
	if got := scanBudgetFor(1000); got != minScanBudget {
		t.Fatalf("1000 queues: %d", got)
	}
}

func TestLikePatternEscapes(t *testing.T) {
	if got := likePattern(`50%_off\`); got != `%50\%\_off\\%` {
		t.Fatalf("likePattern = %q", got)
	}
}

func run(id string, queue string) RunSummary {
	return RunSummary{RunID: id, QueueName: queue}
}

func ids(items []RunSummary) string {
	parts := make([]string, len(items))
	for i, item := range items {
		parts[i] = item.RunID
	}
	return strings.Join(parts, ",")
}

func TestMergePagesOlder(t *testing.T) {
	f := &taskListFilter{limit: 3}
	resp := &TaskListResponse{}
	mergePages(resp, []queuePage{
		// Queue a returned limit+1 rows: complete down to "6".
		{items: []RunSummary{run("9", "a"), run("8", "a"), run("7", "a"), run("6", "a")}, bound: "6"},
		// Queue b is exhausted.
		{items: []RunSummary{run("85", "b"), run("1", "b")}},
	}, f)
	if got := ids(resp.Items); got != "9,85,8" {
		t.Fatalf("items = %s", got)
	}
	if !resp.HasOlder || resp.OlderThan != "8" {
		t.Fatalf("older = %v %q", resp.HasOlder, resp.OlderThan)
	}
	if resp.HasNewer || resp.NewerThan != "" {
		t.Fatalf("first page must not have newer: %v %q", resp.HasNewer, resp.NewerThan)
	}
}

func TestMergePagesDropsRunsBeyondIncompleteQueue(t *testing.T) {
	// Queue a scanned its budget without filling the page; anything from b
	// below a's bound could be missing matches from a, so it is held back.
	f := &taskListFilter{limit: 10, cursor: "z"}
	resp := &TaskListResponse{}
	mergePages(resp, []queuePage{
		{items: []RunSummary{run("8", "a")}, bound: "5", scanLimited: true},
		{items: []RunSummary{run("7", "b"), run("4", "b"), run("2", "b")}},
	}, f)
	if got := ids(resp.Items); got != "8,7" {
		t.Fatalf("items = %s", got)
	}
	if !resp.HasOlder || resp.OlderThan != "5" || !resp.ScanLimited {
		t.Fatalf("expected continuation at bound: %+v", resp)
	}
	if !resp.HasNewer || resp.NewerThan != "8" {
		t.Fatalf("newer = %v %q", resp.HasNewer, resp.NewerThan)
	}
}

func TestMergePagesNewer(t *testing.T) {
	f := &taskListFilter{limit: 2, newer: true, cursor: "3"}
	resp := &TaskListResponse{}
	mergePages(resp, []queuePage{
		{items: []RunSummary{run("4", "a"), run("6", "a"), run("8", "a")}, bound: "8"},
		{items: []RunSummary{run("5", "b")}},
	}, f)
	if got := ids(resp.Items); got != "5,4" {
		t.Fatalf("items = %s (want newest first)", got)
	}
	if !resp.HasNewer || resp.NewerThan != "5" || !resp.HasOlder || resp.OlderThan != "4" {
		t.Fatalf("cursors: %+v", resp)
	}
}

func TestRoutesRejectWrongMethod(t *testing.T) {
	srv := &Server{}
	handler := srv.routes()
	for _, path := range []string{"/api/tasks/retry", "/api/tasks/cancel"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		resp := httptest.NewRecorder()
		handler.ServeHTTP(resp, req)
		if resp.Code == http.StatusOK {
			t.Fatalf("GET %s = %d, want an error", path, resp.Code)
		}
	}
}

func TestTaskListRejectsInvalidParameters(t *testing.T) {
	srv := &Server{}
	for _, query := range []string{"failedRunScope=sometimes", "status=bogus", "cursor=nope", "taskId=123"} {
		req := httptest.NewRequest(http.MethodGet, "/api/tasks?"+query, nil)
		resp := httptest.NewRecorder()
		srv.handleTasks(resp, req)
		if resp.Code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d, want 400", query, resp.Code)
		}
		if !strings.Contains(resp.Body.String(), `"error"`) {
			t.Fatalf("%s: expected JSON error, got %q", query, resp.Body.String())
		}
	}
}

func TestCompressionMiddleware(t *testing.T) {
	handler := withCompression(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"hello": strings.Repeat("x", 2000)})
	}))
	req := httptest.NewRequest(http.MethodGet, "/api/x", nil)
	req.Header.Set("Accept-Encoding", "gzip, br")
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	if resp.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected gzip, headers %v", resp.Header())
	}
	if resp.Body.Len() > 200 {
		t.Fatalf("body not compressed: %d bytes", resp.Body.Len())
	}
}

func TestFanOutLimitsConcurrency(t *testing.T) {
	var mu sync.Mutex
	inFlight, peak := 0, 0
	errs := fanOut(t.Context(), 20, 3, func(ctx context.Context, i int) error {
		mu.Lock()
		inFlight++
		peak = max(peak, inFlight)
		mu.Unlock()
		time.Sleep(2 * time.Millisecond)
		mu.Lock()
		inFlight--
		mu.Unlock()
		if i == 7 {
			return fmt.Errorf("boom")
		}
		return nil
	})
	if peak > 3 {
		t.Fatalf("peak concurrency %d > 3", peak)
	}
	for i, err := range errs {
		if (err != nil) != (i == 7) {
			t.Fatalf("errs[%d] = %v", i, err)
		}
	}
}
