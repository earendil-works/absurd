package absurd

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

type taskContextKey struct{}

// TaskContext carries metadata about the currently running task and also acts
// as a context.Context so it can be passed directly into normal Go APIs.
type TaskContext struct {
	context.Context

	client       *Client
	queueName    string
	taskID       string
	claim        runClaim
	taskName     string
	attempt      int
	claimTimeout time.Duration

	headersRaw      json.RawMessage
	wakeEvent       string
	eventRaw        json.RawMessage
	onLeaseExtended func(time.Duration)

	mu              sync.Mutex
	headersCache    map[string]any
	checkpointCache map[string]json.RawMessage
	stepNameCounter map[string]int
}

var errInvalidTaskHeaders = errors.New("absurd: invalid task headers")

func newTaskContext(parent context.Context, client *Client, queueName string, task claimedTask, claimTimeout time.Duration, onLeaseExtended func(time.Duration)) (*TaskContext, error) {
	headersCache, err := decodeTaskHeaders(task.HeadersRaw)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errInvalidTaskHeaders, err)
	}

	effectiveLease := normalizeLeaseDuration(claimTimeout, defaultClaimTimeout)
	taskCtx := &TaskContext{
		client:          client,
		queueName:       queueName,
		taskID:          task.TaskID,
		claim:           task.claim,
		taskName:        task.TaskName,
		attempt:         task.Attempt,
		claimTimeout:    effectiveLease,
		headersRaw:      cloneRawJSON(task.HeadersRaw),
		wakeEvent:       task.WakeEvent,
		eventRaw:        cloneRawJSON(task.EventRaw),
		onLeaseExtended: onLeaseExtended,
		headersCache:    headersCache,
		checkpointCache: make(map[string]json.RawMessage),
		stepNameCounter: make(map[string]int),
	}
	taskCtx.Context = context.WithValue(parent, taskContextKey{}, taskCtx)

	rows, err := client.db.QueryContext(taskCtx, `SELECT checkpoint_name, state
       FROM absurd.get_task_checkpoint_states($1, $2, $3)`, queueName, task.TaskID, task.claim.runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var checkpointName string
		var state []byte
		if err := rows.Scan(&checkpointName, &state); err != nil {
			return nil, err
		}
		taskCtx.checkpointCache[checkpointName] = normalizeRawJSON(state)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return taskCtx, nil
}

func decodeTaskHeaders(raw json.RawMessage) (map[string]any, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return map[string]any{}, nil
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return nil, err
	}
	if decoded == nil {
		return map[string]any{}, nil
	}
	headers, ok := decoded.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("headers payload must be a JSON object")
	}
	return headers, nil
}

func (t *TaskContext) TaskID() string    { return t.taskID }
func (t *TaskContext) RunID() string     { return t.claim.runID }
func (t *TaskContext) TaskName() string  { return t.taskName }
func (t *TaskContext) QueueName() string { return t.queueName }
func (t *TaskContext) Attempt() int      { return t.attempt }

func (t *TaskContext) Headers() map[string]any {
	t.mu.Lock()
	defer t.mu.Unlock()
	return cloneMap(t.headersCache)
}

func (t *TaskContext) notifyLeaseExtended(d time.Duration) {
	if t.onLeaseExtended != nil {
		t.onLeaseExtended(d)
	}
}

// TaskFromContext returns the active task context if one is present.
func TaskFromContext(ctx context.Context) (*TaskContext, bool) {
	if ctx == nil {
		return nil, false
	}
	taskCtx, ok := ctx.Value(taskContextKey{}).(*TaskContext)
	return taskCtx, ok
}

// MustTaskContext returns the active task context or panics.
func MustTaskContext(ctx context.Context) *TaskContext {
	taskCtx, ok := TaskFromContext(ctx)
	if !ok {
		panic(ErrNoTaskContext)
	}
	return taskCtx
}

func requireTaskContext(ctx context.Context) (*TaskContext, error) {
	taskCtx, ok := TaskFromContext(ctx)
	if !ok {
		return nil, ErrNoTaskContext
	}
	return taskCtx, nil
}

func (t *TaskContext) nextCheckpointName(name string) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	count := t.stepNameCounter[name] + 1
	t.stepNameCounter[name] = count
	if count == 1 {
		return name
	}
	return fmt.Sprintf("%s#%d", name, count)
}

func (t *TaskContext) lookupCheckpoint(ctx context.Context, checkpointName string) (json.RawMessage, bool, error) {
	t.mu.Lock()
	cached, ok := t.checkpointCache[checkpointName]
	t.mu.Unlock()
	if ok {
		return cloneRawJSON(cached), true, nil
	}

	row := t.client.db.QueryRowContext(ctx, `SELECT state
       FROM absurd.get_task_checkpoint_state($1, $2, $3)`, t.queueName, t.taskID, checkpointName)
	var state []byte
	if err := row.Scan(&state); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, nil
		}
		return nil, false, err
	}
	raw := normalizeRawJSON(state)
	t.mu.Lock()
	t.checkpointCache[checkpointName] = cloneRawJSON(raw)
	t.mu.Unlock()
	return raw, true, nil
}

func (t *TaskContext) persistCheckpoint(ctx context.Context, checkpointName string, value any) error {
	raw, err := marshalJSON(value)
	if err != nil {
		return err
	}
	err = t.claim.exec(ctx, t.client.db, `SELECT absurd.set_task_checkpoint_state($1, $2, $3, $4, $5, $6)`,
		t.queueName,
		t.taskID,
		checkpointName,
		string(raw),
		t.claim.runID,
		durationSecondsOrDefault(t.claimTimeout, defaultClaimTimeout),
	)
	if err != nil {
		return err
	}
	t.notifyLeaseExtended(t.claimTimeout)
	t.mu.Lock()
	t.checkpointCache[checkpointName] = cloneRawJSON(raw)
	t.mu.Unlock()
	return nil
}

func (t *TaskContext) scheduleRunAfter(ctx context.Context, d time.Duration) error {
	return t.claim.exec(ctx, t.client.db,
		`SELECT absurd.schedule_run($1, $2, absurd.current_time() + make_interval(secs => $3::double precision))`,
		t.queueName,
		t.claim.runID,
		d.Seconds(),
	)
}

func (t *TaskContext) heartbeat(ctx context.Context, d time.Duration) error {
	lease := normalizeLeaseDuration(d, t.claimTimeout)
	err := t.claim.exec(ctx, t.client.db, `SELECT absurd.extend_claim($1, $2, $3)`, t.queueName, t.claim.runID, durationSeconds(lease))
	if err != nil {
		return err
	}
	t.notifyLeaseExtended(lease)
	return nil
}

// AwaitTaskResult waits for another task to reach a terminal state.
func (t *TaskContext) AwaitTaskResult(ctx context.Context, queueName, taskID string, options ...AwaitTaskResultOptions) (TaskResultSnapshot, error) {
	opts := first(options)
	validatedQueue, err := validateQueueName(queueName)
	if err != nil {
		return TaskResultSnapshot{}, err
	}
	if validatedQueue == t.queueName {
		return TaskResultSnapshot{}, fmt.Errorf("TaskContext.AwaitTaskResult cannot wait on tasks in the same queue because this can deadlock workers. Spawn the child in a different queue")
	}
	stepName := opts.StepName
	if stepName == "" {
		stepName = "$awaitTaskResult:" + taskID
	}
	checkpointName := t.nextCheckpointName(stepName)
	raw, found, err := t.lookupCheckpoint(ctx, checkpointName)
	if err != nil {
		return TaskResultSnapshot{}, err
	}
	if found {
		var snapshot TaskResultSnapshot
		if err := unmarshalJSON(raw, &snapshot); err != nil {
			return TaskResultSnapshot{}, err
		}
		return snapshot, nil
	}
	heartbeatInterval := t.claimTimeout / 2
	if heartbeatInterval < minHeartbeatInterval {
		heartbeatInterval = minHeartbeatInterval
	}
	nextHeartbeatAt := time.Now().Add(heartbeatInterval)
	snapshot, err := awaitTaskResultWithBackoff(ctx, func(ctx context.Context) (*TaskResultSnapshot, error) {
		return fetchTaskResultSnapshot(ctx, t.client.db, validatedQueue, taskID)
	}, taskID, opts.Timeout, func() error {
		if time.Now().Before(nextHeartbeatAt) {
			return nil
		}
		nextHeartbeatAt = time.Now().Add(heartbeatInterval)
		return t.heartbeat(ctx, 0)
	})
	if err != nil {
		return TaskResultSnapshot{}, err
	}
	if err := t.persistCheckpoint(ctx, checkpointName, snapshot); err != nil {
		return TaskResultSnapshot{}, err
	}
	return snapshot, nil
}

// Step runs an idempotent step whose result is checkpointed in Postgres.
func Step[T any](ctx context.Context, name string, fn func(context.Context) (T, error)) (T, error) {
	handle, err := BeginStep[T](ctx, name)
	if err != nil {
		return zero[T](), err
	}
	if handle.Done {
		return handle.State, nil
	}
	value, err := fn(ctx)
	if err != nil {
		return zero[T](), err
	}
	return handle.CompleteStep(ctx, value)
}

// BeginStep starts a decomposed step and returns whether its state already exists.
func BeginStep[T any](ctx context.Context, name string) (StepHandle[T], error) {
	task, err := requireTaskContext(ctx)
	if err != nil {
		return zero[StepHandle[T]](), err
	}
	checkpointName := task.nextCheckpointName(name)
	raw, found, err := task.lookupCheckpoint(ctx, checkpointName)
	if err != nil {
		return zero[StepHandle[T]](), err
	}
	if !found {
		return StepHandle[T]{
			Name:           name,
			CheckpointName: checkpointName,
			Done:           false,
		}, nil
	}
	var value T
	if err := unmarshalJSON(raw, &value); err != nil {
		return zero[StepHandle[T]](), err
	}
	return StepHandle[T]{
		Name:           name,
		CheckpointName: checkpointName,
		Done:           true,
		State:          value,
	}, nil
}

// SleepFor suspends the task until the duration elapses.
func SleepFor(ctx context.Context, stepName string, d time.Duration) error {
	return SleepUntil(ctx, stepName, time.Now().UTC().Add(d))
}

// SleepUntil suspends the task until the given time.
func SleepUntil(ctx context.Context, stepName string, wakeAt time.Time) error {
	task, err := requireTaskContext(ctx)
	if err != nil {
		return err
	}
	checkpointName := task.nextCheckpointName(stepName)
	raw, found, err := task.lookupCheckpoint(ctx, checkpointName)
	if err != nil {
		return err
	}
	actualWakeAt := wakeAt
	if found {
		var wakeAtString string
		if err := unmarshalJSON(raw, &wakeAtString); err != nil {
			return err
		}
		if wakeAtString != "" {
			parsed, err := time.Parse(time.RFC3339Nano, wakeAtString)
			if err != nil {
				return err
			}
			actualWakeAt = parsed
		}
	} else {
		if err := task.persistCheckpoint(ctx, checkpointName, wakeAt.UTC().Format(time.RFC3339Nano)); err != nil {
			return err
		}
	}
	remaining := time.Until(actualWakeAt)
	if remaining > 0 {
		if err := task.scheduleRunAfter(ctx, remaining); err != nil {
			return err
		}
		return errSuspend
	}
	return nil
}

// AwaitEvent durably waits for an event and returns its payload.
func AwaitEvent[T any](ctx context.Context, eventName string, options ...AwaitEventOptions) (T, error) {
	opts := first(options)
	task, err := requireTaskContext(ctx)
	if err != nil {
		return zero[T](), err
	}
	stepName := opts.StepName
	if stepName == "" {
		stepName = "$awaitEvent:" + eventName
	}
	checkpointName := task.nextCheckpointName(stepName)
	raw, found, err := task.lookupCheckpoint(ctx, checkpointName)
	if err != nil {
		return zero[T](), err
	}
	if found {
		var value T
		if err := unmarshalJSON(raw, &value); err != nil {
			return zero[T](), err
		}
		return value, nil
	}
	var timeoutSeconds any = nil
	if opts.Timeout > 0 {
		timeoutSeconds = durationSeconds(opts.Timeout)
	} else if opts.Timeout < 0 {
		timeoutSeconds = 0
	}
	query, args := task.claim.bind(`SELECT should_suspend, payload
        FROM absurd.await_event($1, $2, $3, $4, $5, $6)`,
		task.queueName,
		task.taskID,
		task.claim.runID,
		checkpointName,
		eventName,
		timeoutSeconds,
	)
	row := task.client.db.QueryRowContext(ctx, query, args...)
	var shouldSuspend bool
	var payload []byte
	if err := row.Scan(&shouldSuspend, &payload); err != nil {
		return zero[T](), mapTaskStateError(err)
	}
	if shouldSuspend {
		return zero[T](), errSuspend
	}
	if payload == nil {
		task.mu.Lock()
		task.wakeEvent = ""
		task.eventRaw = nil
		task.mu.Unlock()
		return zero[T](), newTimeoutError(`timed out waiting for event %q`, eventName)
	}
	raw = normalizeRawJSON(payload)
	task.mu.Lock()
	task.checkpointCache[checkpointName] = cloneRawJSON(raw)
	task.wakeEvent = ""
	task.eventRaw = nil
	task.mu.Unlock()
	var value T
	if err := unmarshalJSON(raw, &value); err != nil {
		return zero[T](), err
	}
	return value, nil
}

// AwaitedEvent is the event that woke an [AwaitAnyEvent] call.
type AwaitedEvent[T any] struct {
	Name    string
	Payload T
}

// AwaitAnyEvent durably waits for the first of several events and returns
// its name and payload.
//
// If one of the events was already emitted, it returns at once with the
// earliest emitted one. Otherwise the run suspends until one of the events
// is emitted or the timeout passes. A timeout is not an error: it returns
// nil, and the result is checkpointed, so a replay returns nil again even
// if one of the events is emitted later.
//
// The default step name is "$awaitAnyEvent:" followed by the SHA-256 hex
// digest of the sorted, de-duplicated event names joined with NUL, so the
// checkpoint name is the same in every SDK.
func AwaitAnyEvent[T any](ctx context.Context, eventNames []string, options ...AwaitEventOptions) (*AwaitedEvent[T], error) {
	opts := first(options)
	task, err := requireTaskContext(ctx)
	if err != nil {
		return nil, err
	}
	stepName := opts.StepName
	if stepName == "" {
		stepName = awaitAnyEventStepName(eventNames)
	}
	checkpointName := task.nextCheckpointName(stepName)
	raw, found, err := task.lookupCheckpoint(ctx, checkpointName)
	if err != nil {
		return nil, err
	}
	if found {
		return awaitedEventFromCheckpoint[T](raw)
	}
	var timeoutSeconds any = nil
	if opts.Timeout > 0 {
		timeoutSeconds = durationSeconds(opts.Timeout)
	} else if opts.Timeout < 0 {
		timeoutSeconds = 0
	}
	namesJSON, err := marshalJSON(eventNames)
	if err != nil {
		return nil, err
	}
	query, args := task.claim.bind(`SELECT should_suspend, event_name, payload
        FROM absurd.await_any_event($1, $2, $3, $4, ARRAY(SELECT jsonb_array_elements_text($5::jsonb)), $6)`,
		task.queueName,
		task.taskID,
		task.claim.runID,
		checkpointName,
		string(namesJSON),
		timeoutSeconds,
	)
	row := task.client.db.QueryRowContext(ctx, query, args...)
	var shouldSuspend bool
	var eventName sql.NullString
	var payload []byte
	if err := row.Scan(&shouldSuspend, &eventName, &payload); err != nil {
		return nil, mapTaskStateError(err)
	}
	if shouldSuspend {
		return nil, errSuspend
	}
	state := awaitedEventCheckpoint{Payload: normalizeRawJSON(payload)}
	if eventName.Valid {
		state.EventName = &eventName.String
	}
	raw, err = marshalJSON(state)
	if err != nil {
		return nil, err
	}
	task.mu.Lock()
	task.checkpointCache[checkpointName] = cloneRawJSON(raw)
	task.mu.Unlock()
	return awaitedEventFromCheckpoint[T](raw)
}

type awaitedEventCheckpoint struct {
	EventName *string         `json:"event_name"`
	Payload   json.RawMessage `json:"payload"`
}

func awaitAnyEventStepName(eventNames []string) string {
	names := slices.Compact(slices.Sorted(slices.Values(eventNames)))
	digest := sha256.Sum256([]byte(strings.Join(names, "\x00")))
	return "$awaitAnyEvent:" + hex.EncodeToString(digest[:])
}

func awaitedEventFromCheckpoint[T any](raw json.RawMessage) (*AwaitedEvent[T], error) {
	var state awaitedEventCheckpoint
	if err := unmarshalJSON(raw, &state); err != nil {
		return nil, err
	}
	if state.EventName == nil {
		return nil, nil
	}
	event := &AwaitedEvent[T]{Name: *state.EventName}
	if err := unmarshalJSON(state.Payload, &event.Payload); err != nil {
		return nil, err
	}
	return event, nil
}

// Heartbeat extends the current run lease.
func Heartbeat(ctx context.Context, d time.Duration) error {
	task, err := requireTaskContext(ctx)
	if err != nil {
		return err
	}
	return task.heartbeat(ctx, d)
}

// EmitEvent emits an event on the current task's queue.
func EmitEvent(ctx context.Context, eventName string, payload any) error {
	if eventName == "" {
		return fmt.Errorf("event name must be a non-empty string")
	}
	task, err := requireTaskContext(ctx)
	if err != nil {
		return err
	}
	raw, err := marshalJSON(payload)
	if err != nil {
		return err
	}
	_, err = task.client.db.ExecContext(ctx, `SELECT absurd.emit_event($1, $2, $3)`, task.queueName, eventName, string(raw))
	return err
}
