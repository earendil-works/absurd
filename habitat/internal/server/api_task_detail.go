package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
)

// TaskRecord is a row of the task table.  Rows are read with to_jsonb so
// that columns added or removed across schema versions do not break Habitat.
type TaskRecord struct {
	TaskID           string          `json:"task_id"`
	TaskName         string          `json:"task_name"`
	Params           json.RawMessage `json:"params"`
	Headers          json.RawMessage `json:"headers"`
	RetryStrategy    json.RawMessage `json:"retry_strategy"`
	MaxAttempts      *int64          `json:"max_attempts"`
	Cancellation     json.RawMessage `json:"cancellation"`
	EnqueueAt        *time.Time      `json:"enqueue_at"`
	FirstStartedAt   *time.Time      `json:"first_started_at"`
	State            string          `json:"state"`
	Attempts         int64           `json:"attempts"`
	LastAttemptRun   *string         `json:"last_attempt_run"`
	CompletedPayload json.RawMessage `json:"completed_payload"`
	CancelledAt      *time.Time      `json:"cancelled_at"`
	IdempotencyKey   *string         `json:"idempotency_key"`
}

// RunRecord is a row of the runs table.
type RunRecord struct {
	RunID          string          `json:"run_id"`
	TaskID         string          `json:"task_id"`
	Attempt        int64           `json:"attempt"`
	State          string          `json:"state"`
	ClaimedBy      *string         `json:"claimed_by"`
	ClaimExpiresAt *time.Time      `json:"claim_expires_at"`
	AvailableAt    *string         `json:"available_at"`
	WakeEvent      *string         `json:"wake_event"`
	EventPayload   json.RawMessage `json:"event_payload"`
	StartedAt      *time.Time      `json:"started_at"`
	CompletedAt    *time.Time      `json:"completed_at"`
	FailedAt       *time.Time      `json:"failed_at"`
	Result         json.RawMessage `json:"result"`
	FailureReason  json.RawMessage `json:"failure_reason"`
	CreatedAt      *time.Time      `json:"created_at"`
}

type Task struct {
	TaskID           string          `json:"taskId"`
	QueueName        string          `json:"queueName"`
	TaskName         string          `json:"taskName"`
	Status           string          `json:"status"`
	Attempts         int64           `json:"attempts"`
	MaxAttempts      *int64          `json:"maxAttempts,omitempty"`
	EnqueuedAt       *time.Time      `json:"enqueuedAt,omitempty"`
	FirstStartedAt   *time.Time      `json:"firstStartedAt,omitempty"`
	CancelledAt      *time.Time      `json:"cancelledAt,omitempty"`
	IdempotencyKey   *string         `json:"idempotencyKey,omitempty"`
	LastAttemptRunID *string         `json:"lastAttemptRunId,omitempty"`
	Params           json.RawMessage `json:"params,omitempty"`
	Headers          json.RawMessage `json:"headers,omitempty"`
	RetryStrategy    json.RawMessage `json:"retryStrategy,omitempty"`
	Cancellation     json.RawMessage `json:"cancellation,omitempty"`
	Result           json.RawMessage `json:"result,omitempty"`
}

type Run struct {
	RunID          string          `json:"runId"`
	Attempt        int64           `json:"attempt"`
	Status         string          `json:"status"`
	WorkerID       *string         `json:"workerId,omitempty"`
	ClaimExpiresAt *time.Time      `json:"claimExpiresAt,omitempty"`
	AvailableAt    *time.Time      `json:"availableAt,omitempty"`
	WakeEvent      *string         `json:"wakeEvent,omitempty"`
	EventPayload   json.RawMessage `json:"eventPayload,omitempty"`
	CreatedAt      *time.Time      `json:"createdAt,omitempty"`
	StartedAt      *time.Time      `json:"startedAt,omitempty"`
	CompletedAt    *time.Time      `json:"completedAt,omitempty"`
	FailedAt       *time.Time      `json:"failedAt,omitempty"`
	Result         json.RawMessage `json:"result,omitempty"`
	FailureReason  json.RawMessage `json:"failureReason,omitempty"`
}

type Checkpoint struct {
	StepName   string          `json:"stepName"`
	Status     string          `json:"status"`
	OwnerRunID *string         `json:"ownerRunId,omitempty"`
	UpdatedAt  time.Time       `json:"updatedAt"`
	Size       int64           `json:"size"`
	State      json.RawMessage `json:"state,omitempty"`
	// Large states are left out of the detail response and fetched on
	// demand.
	StateOmitted bool `json:"stateOmitted,omitempty"`
}

type Wait struct {
	RunID     string     `json:"runId"`
	StepName  string     `json:"stepName"`
	EventName string     `json:"eventName"`
	TimeoutAt *time.Time `json:"timeoutAt,omitempty"`
	CreatedAt time.Time  `json:"createdAt"`
	Emitted   bool       `json:"emitted"`
	EmittedAt *time.Time `json:"emittedAt,omitempty"`
}

type TaskDetail struct {
	Task        Task         `json:"task"`
	Runs        []Run        `json:"runs"`
	RunCount    int64        `json:"runCount"`
	Checkpoints []Checkpoint `json:"checkpoints"`
	Waits       []Wait       `json:"waits"`
}

const (
	maxDetailRuns        = 100
	maxDetailCheckpoints = 1000
	inlineStateMaxBytes  = 64 << 10
)

func (s *Server) handleTaskDetail(w http.ResponseWriter, r *http.Request) {
	taskID, err := uuid.Parse(r.PathValue("taskId"))
	if err != nil {
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	queueName, err := s.resolveQueueForID(ctx, r.URL.Query().Get("queue"), taskID.String(), "task")
	if err != nil {
		writeQueryError(w, ctx, "task", err)
		return
	}
	detail, err := s.loadTaskDetail(ctx, queueName, taskID.String())
	if err != nil {
		writeQueryError(w, ctx, "task", err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) loadTask(ctx context.Context, queueName, taskID string) (Task, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, fmt.Sprintf(
		`SELECT to_jsonb(t) FROM absurd.%s t WHERE t.task_id = $1`, queueTable("t", queueName),
	), taskID).Scan(&raw)
	if err == sql.ErrNoRows {
		return Task{}, errNotFound
	}
	if err != nil {
		return Task{}, err
	}
	var rec TaskRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return Task{}, fmt.Errorf("decode task: %w", err)
	}
	return Task{
		TaskID:           rec.TaskID,
		QueueName:        queueName,
		TaskName:         rec.TaskName,
		Status:           rec.State,
		Attempts:         rec.Attempts,
		MaxAttempts:      rec.MaxAttempts,
		EnqueuedAt:       rec.EnqueueAt,
		FirstStartedAt:   rec.FirstStartedAt,
		CancelledAt:      rec.CancelledAt,
		IdempotencyKey:   rec.IdempotencyKey,
		LastAttemptRunID: rec.LastAttemptRun,
		Params:           jsonOrNil(rec.Params),
		Headers:          jsonOrNil(rec.Headers),
		RetryStrategy:    jsonOrNil(rec.RetryStrategy),
		Cancellation:     jsonOrNil(rec.Cancellation),
		Result:           jsonOrNil(rec.CompletedPayload),
	}, nil
}

func (s *Server) loadTaskDetail(ctx context.Context, queueName, taskID string) (*TaskDetail, error) {
	task, err := s.loadTask(ctx, queueName, taskID)
	if err != nil {
		return nil, err
	}
	detail := &TaskDetail{Task: task, Runs: []Run{}, Checkpoints: []Checkpoint{}, Waits: []Wait{}}

	errs := fanOut(ctx, 3, 3, func(ctx context.Context, i int) error {
		switch i {
		case 0:
			runs, count, err := s.loadRuns(ctx, queueName, "r.task_id = $1", taskID)
			detail.Runs, detail.RunCount = runs, count
			return err
		case 1:
			cps, err := s.loadCheckpoints(ctx, queueName, "task_id = $1", taskID)
			detail.Checkpoints = cps
			return err
		default:
			waits, err := s.loadWaits(ctx, queueName, "w.task_id = $1", taskID)
			detail.Waits = waits
			return err
		}
	})
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return detail, nil
}

func (s *Server) loadRuns(ctx context.Context, queueName, cond string, arg any) ([]Run, int64, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT to_jsonb(r), count(*) OVER ()
		FROM absurd.%s r
		WHERE %s
		ORDER BY r.run_id DESC
		LIMIT %d
	`, queueTable("r", queueName), cond, maxDetailRuns), arg)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	runs := []Run{}
	var total int64
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw, &total); err != nil {
			return nil, 0, err
		}
		var rec RunRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			return nil, 0, fmt.Errorf("decode run: %w", err)
		}
		runs = append(runs, Run{
			RunID:          rec.RunID,
			Attempt:        rec.Attempt,
			Status:         rec.State,
			WorkerID:       rec.ClaimedBy,
			ClaimExpiresAt: rec.ClaimExpiresAt,
			AvailableAt:    parseJSONTime(rec.AvailableAt),
			WakeEvent:      rec.WakeEvent,
			EventPayload:   jsonOrNil(rec.EventPayload),
			CreatedAt:      rec.CreatedAt,
			StartedAt:      rec.StartedAt,
			CompletedAt:    rec.CompletedAt,
			FailedAt:       rec.FailedAt,
			Result:         jsonOrNil(rec.Result),
			FailureReason:  jsonOrNil(rec.FailureReason),
		})
	}
	return runs, total, rows.Err()
}

func (s *Server) loadCheckpoints(ctx context.Context, queueName, cond string, args ...any) ([]Checkpoint, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT checkpoint_name, status, owner_run_id::text, updated_at, x.size,
		       CASE WHEN x.size <= %d THEN state END
		FROM absurd.%s
		CROSS JOIN LATERAL (SELECT coalesce(octet_length(state::text), 0)::bigint AS size) x
		WHERE %s
		ORDER BY updated_at, checkpoint_name
		LIMIT %d
	`, inlineStateMaxBytes, queueTable("c", queueName), cond, maxDetailCheckpoints), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cps := []Checkpoint{}
	for rows.Next() {
		var cp Checkpoint
		var owner sql.NullString
		var state []byte
		if err := rows.Scan(&cp.StepName, &cp.Status, &owner, &cp.UpdatedAt, &cp.Size, &state); err != nil {
			return nil, err
		}
		cp.OwnerRunID = nullableString(owner)
		cp.State = nullableJSON(state)
		cp.StateOmitted = state == nil && cp.Size > inlineStateMaxBytes
		cps = append(cps, cp)
	}
	return cps, rows.Err()
}

func (s *Server) loadWaits(ctx context.Context, queueName, cond string, arg any) ([]Wait, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT w.run_id::text, w.step_name, w.event_name,
		       CASE WHEN isfinite(w.timeout_at) THEN w.timeout_at END, w.created_at,
		       e.payload IS NOT NULL, CASE WHEN e.payload IS NOT NULL THEN e.emitted_at END
		FROM absurd.%s w
		LEFT JOIN absurd.%s e ON e.event_name = w.event_name
		WHERE %s
		ORDER BY w.created_at DESC
		LIMIT 100
	`, queueTable("w", queueName), queueTable("e", queueName), cond), arg)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	waits := []Wait{}
	for rows.Next() {
		var wt Wait
		var timeoutAt, emittedAt sql.NullTime
		if err := rows.Scan(&wt.RunID, &wt.StepName, &wt.EventName, &timeoutAt, &wt.CreatedAt, &wt.Emitted, &emittedAt); err != nil {
			return nil, err
		}
		wt.TimeoutAt = nullableTime(timeoutAt)
		wt.EmittedAt = nullableTime(emittedAt)
		waits = append(waits, wt)
	}
	return waits, rows.Err()
}

// handleCheckpointState returns one checkpoint's state, for states too large
// to include in the task detail.
func (s *Server) handleCheckpointState(w http.ResponseWriter, r *http.Request) {
	taskID, err := uuid.Parse(r.PathValue("taskId"))
	if err != nil {
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	name := r.URL.Query().Get("name")
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	queueName, err := s.resolveQueueForID(ctx, r.URL.Query().Get("queue"), taskID.String(), "task")
	if err != nil {
		writeQueryError(w, ctx, "checkpoint", err)
		return
	}
	var state []byte
	err = s.db.QueryRowContext(ctx, fmt.Sprintf(
		`SELECT state FROM absurd.%s WHERE task_id = $1 AND checkpoint_name = $2`, queueTable("c", queueName),
	), taskID.String(), name).Scan(&state)
	if err == sql.ErrNoRows {
		writeError(w, http.StatusNotFound, "checkpoint not found")
		return
	}
	if err != nil {
		writeQueryError(w, ctx, "checkpoint", err)
		return
	}
	if state == nil {
		state = []byte("null")
	}
	writeJSON(w, http.StatusOK, map[string]any{"state": json.RawMessage(state)})
}

// RunDetail is what the task list shows when a run is expanded in place.
type RunDetail struct {
	Task        Task         `json:"task"`
	Run         Run          `json:"run"`
	Checkpoints []Checkpoint `json:"checkpoints"`
	Waits       []Wait       `json:"waits"`
}

func (s *Server) handleRunDetail(w http.ResponseWriter, r *http.Request) {
	runID, err := uuid.Parse(r.PathValue("runId"))
	if err != nil {
		writeError(w, http.StatusNotFound, "run not found")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	queueName, err := s.resolveQueueForID(ctx, r.URL.Query().Get("queue"), runID.String(), "run")
	if err != nil {
		writeQueryError(w, ctx, "run", err)
		return
	}
	runs, _, err := s.loadRuns(ctx, queueName, "r.run_id = $1", runID.String())
	if err != nil {
		writeQueryError(w, ctx, "run", err)
		return
	}
	if len(runs) == 0 {
		writeError(w, http.StatusNotFound, "run not found")
		return
	}
	detail := RunDetail{Run: runs[0]}

	var taskID string
	if err := s.db.QueryRowContext(ctx, fmt.Sprintf(
		`SELECT task_id::text FROM absurd.%s WHERE run_id = $1`, queueTable("r", queueName),
	), runID.String()).Scan(&taskID); err != nil {
		writeQueryError(w, ctx, "run", err)
		return
	}

	errs := fanOut(ctx, 3, 3, func(ctx context.Context, i int) error {
		var err error
		switch i {
		case 0:
			detail.Task, err = s.loadTask(ctx, queueName, taskID)
		case 1:
			detail.Checkpoints, err = s.loadCheckpoints(ctx, queueName, "task_id = $1 AND owner_run_id = $2", taskID, runID.String())
		default:
			detail.Waits, err = s.loadWaits(ctx, queueName, "w.run_id = $1", runID.String())
		}
		return err
	})
	for _, err := range errs {
		if err != nil {
			writeQueryError(w, ctx, "run", err)
			return
		}
	}
	writeJSON(w, http.StatusOK, detail)
}

func jsonOrNil(v json.RawMessage) json.RawMessage {
	if len(v) == 0 || string(v) == "null" {
		return nil
	}
	return v
}

// parseJSONTime parses a timestamp from to_jsonb output, which renders the
// infinite timestamps used for waits without a timeout as "infinity".
func parseJSONTime(v *string) *time.Time {
	if v == nil || strings.Contains(*v, "infinity") {
		return nil
	}
	return parseOptionalTime(*v)
}
