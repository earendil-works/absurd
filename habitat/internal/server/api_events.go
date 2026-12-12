package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strings"
	"time"
)

type EventSummary struct {
	QueueName   string    `json:"queueName"`
	EventName   string    `json:"eventName"`
	EmittedAt   time.Time `json:"emittedAt"`
	PayloadSize int64     `json:"payloadSize"`
	Preview     string    `json:"preview"`
	// For awaited events: when the first task still waiting started to,
	// and how many wait.
	AwaitedSince *time.Time `json:"awaitedSince,omitempty"`
	Waiting      int64      `json:"waiting"`
}

type EventListResponse struct {
	Items       []EventSummary `json:"items"`
	OlderCursor string         `json:"olderCursor,omitempty"`
}

const eventPreviewBytes = 240

// handleEvents lists emitted events, newest first.  Pages are keyed by
// (emitted_at, event_name), which the emitted_at index serves directly.
func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := parsePositiveInt(q.Get("limit"), defaultPageSize)
	if limit > maxPageSize {
		limit = maxPageSize
	}
	search := strings.TrimSpace(q.Get("q"))
	exact := strings.TrimSpace(q.Get("eventName"))
	// Events that tasks wait for but nobody emitted yet are stored without a
	// payload; state=awaited lists those instead.
	awaited := q.Get("state") == "awaited"
	after := parseOptionalTime(q.Get("after"))
	before := parseOptionalTime(q.Get("before"))

	var cursorTime *time.Time
	var cursorName string
	if raw := q.Get("cursor"); raw != "" {
		ts, name, ok := strings.Cut(raw, "|")
		cursorTime = parseOptionalTime(ts)
		if !ok || cursorTime == nil {
			writeError(w, http.StatusBadRequest, "invalid cursor")
			return
		}
		cursorName = name
	}

	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()

	queues, err := s.listQueueNames(ctx)
	if err != nil {
		writeQueryError(w, ctx, "events", err)
		return
	}
	if queueFilter := strings.TrimSpace(q.Get("queue")); queueFilter != "" {
		selected := []string{}
		for _, name := range queues {
			if name == queueFilter {
				selected = append(selected, name)
			}
		}
		queues = selected
	}

	perQueue := make([][]EventSummary, len(queues))
	errs := fanOut(ctx, len(queues), s.queryLimit, func(ctx context.Context, i int) error {
		args := &sqlArgs{}
		conds := []string{"payload IS NOT NULL"}
		if awaited {
			conds = []string{"payload IS NULL"}
		}
		if exact != "" {
			conds = append(conds, "event_name = "+args.add(exact))
		}
		if search != "" {
			conds = append(conds, "event_name ILIKE "+args.add(likePattern(search)))
		}
		// Awaited events carry a placeholder emission time, so the time
		// range only applies to emitted ones.
		if after != nil && !awaited {
			conds = append(conds, "emitted_at >= "+args.add(*after))
		}
		if before != nil && !awaited {
			conds = append(conds, "emitted_at <= "+args.add(*before))
		}
		if cursorTime != nil {
			ts := args.add(*cursorTime)
			conds = append(conds, fmt.Sprintf("emitted_at <= %[1]s AND (emitted_at < %[1]s OR event_name < %[2]s)", ts, args.add(cursorName)))
		}
		waiters := "NULL::timestamptz, 0::bigint"
		if awaited {
			waiters = fmt.Sprintf(`(SELECT min(w.created_at) FROM absurd.%[1]s w WHERE w.event_name = e.event_name),
				(SELECT count(*) FROM absurd.%[1]s w WHERE w.event_name = e.event_name)`, queueTable("w", queues[i]))
		}
		rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
			SELECT event_name, emitted_at, coalesce(octet_length(payload::text), 0), coalesce(left(payload::text, %d), ''), %s
			FROM absurd.%s e
			WHERE %s
			ORDER BY emitted_at DESC, event_name DESC
			LIMIT %s
		`, eventPreviewBytes, waiters, queueTable("e", queues[i]), strings.Join(conds, " AND "), args.add(limit+1)), args.values...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			ev := EventSummary{QueueName: queues[i]}
			var since sql.NullTime
			if err := rows.Scan(&ev.EventName, &ev.EmittedAt, &ev.PayloadSize, &ev.Preview, &since, &ev.Waiting); err != nil {
				return err
			}
			ev.AwaitedSince = nullableTime(since)
			perQueue[i] = append(perQueue[i], ev)
		}
		return rows.Err()
	})
	var merged []EventSummary
	for i, err := range errs {
		if err != nil {
			if isContextError(err, ctx) {
				writeQueryError(w, ctx, "events", err)
				return
			}
			log.Printf("events: queue %s: %v", queues[i], err)
			continue
		}
		merged = append(merged, perQueue[i]...)
	}
	sort.Slice(merged, func(i, j int) bool {
		a, b := merged[i], merged[j]
		if !a.EmittedAt.Equal(b.EmittedAt) {
			return a.EmittedAt.After(b.EmittedAt)
		}
		if a.EventName != b.EventName {
			return a.EventName > b.EventName
		}
		return a.QueueName < b.QueueName
	})

	resp := EventListResponse{Items: merged}
	if len(merged) > limit {
		resp.Items = merged[:limit]
		last := resp.Items[limit-1]
		resp.OlderCursor = last.EmittedAt.Format(time.RFC3339Nano) + "|" + last.EventName
	}
	if resp.Items == nil {
		resp.Items = []EventSummary{}
	}
	writeJSON(w, http.StatusOK, resp)
}

type EventWaiter struct {
	TaskID    string     `json:"taskId"`
	RunID     string     `json:"runId"`
	TaskName  string     `json:"taskName"`
	StepName  string     `json:"stepName"`
	TimeoutAt *time.Time `json:"timeoutAt,omitempty"`
	CreatedAt time.Time  `json:"createdAt"`
}

type EventDetail struct {
	QueueName string          `json:"queueName"`
	EventName string          `json:"eventName"`
	Emitted   bool            `json:"emitted"`
	EmittedAt *time.Time      `json:"emittedAt,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Waiters   []EventWaiter   `json:"waiters"`
}

// handleEventDetail returns an event's payload and the tasks waiting for it.
func (s *Server) handleEventDetail(w http.ResponseWriter, r *http.Request) {
	queueName := r.URL.Query().Get("queue")
	eventName := r.URL.Query().Get("name")
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	if _, ok, err := s.lookupQueue(ctx, queueName); err != nil {
		writeQueryError(w, ctx, "event", err)
		return
	} else if !ok {
		writeError(w, http.StatusNotFound, "queue not found")
		return
	}

	detail := EventDetail{QueueName: queueName, EventName: eventName, Waiters: []EventWaiter{}}
	var payload []byte
	var emittedAt sql.NullTime
	found := false
	err := s.db.QueryRowContext(ctx, fmt.Sprintf(
		`SELECT payload, emitted_at FROM absurd.%s WHERE event_name = $1`, queueTable("e", queueName),
	), eventName).Scan(&payload, &emittedAt)
	switch {
	case err == sql.ErrNoRows:
	case err != nil:
		writeQueryError(w, ctx, "event", err)
		return
	default:
		found = true
		if payload != nil {
			detail.Emitted = true
			detail.Payload = payload
			detail.EmittedAt = nullableTime(emittedAt)
		}
	}

	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT w.task_id::text, w.run_id::text, coalesce(t.task_name, ''), w.step_name,
		       CASE WHEN isfinite(w.timeout_at) THEN w.timeout_at END, w.created_at
		FROM absurd.%s w
		LEFT JOIN absurd.%s t ON t.task_id = w.task_id
		WHERE w.event_name = $1
		ORDER BY w.created_at
		LIMIT 200
	`, queueTable("w", queueName), queueTable("t", queueName)), eventName)
	if err != nil {
		writeQueryError(w, ctx, "event", err)
		return
	}
	defer rows.Close()
	for rows.Next() {
		var wt EventWaiter
		var timeoutAt sql.NullTime
		if err := rows.Scan(&wt.TaskID, &wt.RunID, &wt.TaskName, &wt.StepName, &timeoutAt, &wt.CreatedAt); err != nil {
			writeQueryError(w, ctx, "event", err)
			return
		}
		wt.TimeoutAt = nullableTime(timeoutAt)
		detail.Waiters = append(detail.Waiters, wt)
	}
	if err := rows.Err(); err != nil {
		writeQueryError(w, ctx, "event", err)
		return
	}
	if !found && len(detail.Waiters) == 0 {
		writeError(w, http.StatusNotFound, "event not found")
		return
	}
	writeJSON(w, http.StatusOK, detail)
}
