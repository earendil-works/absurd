package server

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
)

// RunSummary is one row of the task list: a single run (attempt) of a task.
type RunSummary struct {
	TaskID      string     `json:"taskId"`
	RunID       string     `json:"runId"`
	QueueName   string     `json:"queueName"`
	TaskName    string     `json:"taskName"`
	Status      string     `json:"status"`
	TaskStatus  string     `json:"taskStatus"`
	Attempt     int        `json:"attempt"`
	MaxAttempts *int64     `json:"maxAttempts,omitempty"`
	CreatedAt   time.Time  `json:"createdAt"`
	StartedAt   *time.Time `json:"startedAt,omitempty"`
	CompletedAt *time.Time `json:"completedAt,omitempty"`
	FailedAt    *time.Time `json:"failedAt,omitempty"`
	AvailableAt *time.Time `json:"availableAt,omitempty"`
	WorkerID    *string    `json:"workerId,omitempty"`
	WakeEvent   *string    `json:"wakeEvent,omitempty"`
	MatchField  string     `json:"matchField,omitempty"`
	Match       string     `json:"match,omitempty"`
}

// TaskListResponse is a page of runs.  Pages are addressed by keyset cursors
// (run IDs), so that the cost of a page does not grow with its depth.
type TaskListResponse struct {
	Items      []RunSummary `json:"items"`
	OlderThan  string       `json:"olderCursor,omitempty"`
	NewerThan  string       `json:"newerCursor,omitempty"`
	HasOlder   bool         `json:"hasOlder"`
	HasNewer   bool         `json:"hasNewer"`
	SearchMode string       `json:"searchMode,omitempty"`
	// When filters cannot use an index, each request examines a bounded
	// number of runs per queue.  ScannedBack is the creation time down to
	// which the result is complete; the next page continues from there.
	ScanLimited bool       `json:"scanLimited"`
	ScannedBack *time.Time `json:"scannedBack,omitempty"`
}

const (
	defaultPageSize = 50
	maxPageSize     = 200
	// For filters without a supporting index (free text, task name,
	// finished states) a request examines a bounded number of runs: up to
	// maxScanBudget per queue, and about totalScanBudget across all queues.
	maxScanBudget   = 50_000
	minScanBudget   = 5_000
	totalScanBudget = 400_000
)

func scanBudgetFor(queueCount int) int {
	if queueCount <= 0 {
		return maxScanBudget
	}
	return min(maxScanBudget, max(minScanBudget, totalScanBudget/queueCount))
}

type taskListFilter struct {
	status       string
	terminalOnly bool
	taskName     string
	taskID       string
	idExact      string
	text         string
	after        *time.Time
	before       *time.Time
	cursor       string
	newer        bool
	limit        int
	budget       int
}

func (f *taskListFilter) bounded() bool {
	if f.taskID != "" || f.idExact != "" {
		return false
	}
	switch f.status {
	case "completed", "failed", "cancelled":
		return true
	}
	return f.text != "" || f.taskName != ""
}

var allStatuses = []string{"pending", "running", "sleeping", "completed", "failed", "cancelled"}

func (s *Server) handleTasks(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter := taskListFilter{
		taskName: strings.TrimSpace(q.Get("taskName")),
		after:    parseOptionalTime(q.Get("after")),
		before:   parseOptionalTime(q.Get("before")),
		newer:    q.Get("direction") == "newer",
		limit:    parsePositiveInt(q.Get("limit"), defaultPageSize),
	}
	if filter.limit > maxPageSize {
		filter.limit = maxPageSize
	}

	if status := strings.ToLower(strings.TrimSpace(q.Get("status"))); status != "" {
		valid := false
		for _, candidate := range allStatuses {
			if candidate == status {
				valid = true
			}
		}
		if !valid {
			writeError(w, http.StatusBadRequest, "unknown status "+status)
			return
		}
		filter.status = status
	}
	switch strings.ToLower(strings.TrimSpace(q.Get("failedRunScope"))) {
	case "", "all":
	case "terminal":
		filter.terminalOnly = filter.status == "failed"
	default:
		writeError(w, http.StatusBadRequest, "failedRunScope must be all or terminal")
		return
	}
	if raw := strings.TrimSpace(q.Get("taskId")); raw != "" {
		id, err := uuid.Parse(raw)
		if err != nil {
			writeError(w, http.StatusBadRequest, "taskId must be a UUID")
			return
		}
		filter.taskID = id.String()
	}
	if raw := strings.TrimSpace(q.Get("cursor")); raw != "" {
		id, err := uuid.Parse(raw)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid cursor")
			return
		}
		filter.cursor = id.String()
	}

	response := TaskListResponse{Items: []RunSummary{}}
	if search := strings.TrimSpace(q.Get("q")); search != "" {
		if id, err := uuid.Parse(search); err == nil {
			filter.idExact = id.String()
			response.SearchMode = "id"
		} else {
			filter.text = search
			response.SearchMode = "text"
		}
	}

	timeout := 20 * time.Second
	if filter.bounded() {
		timeout = 60 * time.Second
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	queues, err := s.listQueueNames(ctx)
	if err != nil {
		writeQueryError(w, ctx, "tasks", err)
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

	filter.budget = scanBudgetFor(len(queues))
	results := make([]queuePage, len(queues))
	errs := fanOut(ctx, len(queues), s.queryLimit, func(ctx context.Context, i int) error {
		page, err := s.fetchQueuePage(ctx, queues[i], &filter)
		results[i] = page
		return err
	})
	for i, err := range errs {
		if err == nil {
			continue
		}
		if isContextError(err, ctx) {
			writeQueryError(w, ctx, "tasks", err)
			return
		}
		log.Printf("task list: queue %s: %v", queues[i], err)
	}

	mergePages(&response, results, &filter)
	writeJSON(w, http.StatusOK, response)
}

// queuePage is the result of one queue's query: up to limit+1 matching runs
// in scan order, and the run ID down to (or up to) which the result is
// complete.  An empty bound means the queue has no further matches.
type queuePage struct {
	items       []RunSummary
	bound       string
	scanLimited bool
}

// mergePages merges the queues' pages into one.  Only the runs inside the
// range that every queue has fully examined are safe to show, as another
// queue might still have matches beyond its bound.
func mergePages(resp *TaskListResponse, pages []queuePage, f *taskListFilter) {
	// In scan order: descending run IDs for older pages, ascending for newer.
	before := func(a, b string) bool {
		if f.newer {
			return a < b
		}
		return a > b
	}

	bound := ""
	var merged []RunSummary
	for _, p := range pages {
		if p.bound != "" && (bound == "" || before(p.bound, bound)) {
			bound = p.bound
		}
		if p.scanLimited {
			resp.ScanLimited = true
		}
		merged = append(merged, p.items...)
	}
	if bound != "" {
		kept := merged[:0]
		for _, item := range merged {
			if !before(bound, item.RunID) {
				kept = append(kept, item)
			}
		}
		merged = kept
	}
	sort.Slice(merged, func(i, j int) bool { return before(merged[i].RunID, merged[j].RunID) })

	more := len(merged) > f.limit || bound != ""
	page := merged
	if len(page) > f.limit {
		page = page[:f.limit]
	}

	// The cursor to continue in scan direction.
	continueAt := bound
	if len(merged) > f.limit {
		continueAt = page[len(page)-1].RunID
	}
	if resp.ScanLimited && continueAt != "" {
		resp.ScannedBack = uuidV7Time(continueAt)
	}

	if f.newer {
		for i, j := 0, len(page)-1; i < j; i, j = i+1, j-1 {
			page[i], page[j] = page[j], page[i]
		}
		resp.HasNewer = more
		resp.NewerThan = continueAt
		resp.HasOlder = true
		if len(page) > 0 {
			resp.OlderThan = page[len(page)-1].RunID
		} else {
			resp.OlderThan = f.cursor
		}
	} else {
		resp.HasOlder = more
		resp.OlderThan = continueAt
		resp.HasNewer = f.cursor != ""
		if len(page) > 0 {
			resp.NewerThan = page[0].RunID
		} else {
			resp.NewerThan = f.cursor
		}
	}
	if !resp.HasOlder {
		resp.OlderThan = ""
	}
	if !resp.HasNewer {
		resp.NewerThan = ""
	}
	resp.Items = page
	if resp.Items == nil {
		resp.Items = []RunSummary{}
	}
}

func uuidV7Time(id string) *time.Time {
	raw := strings.ReplaceAll(id, "-", "")
	if len(raw) < 12 {
		return nil
	}
	b, err := hex.DecodeString(raw[:12])
	if err != nil {
		return nil
	}
	var ms int64
	for _, c := range b {
		ms = ms<<8 | int64(c)
	}
	t := time.UnixMilli(ms).UTC()
	return &t
}

type sqlArgs struct{ values []any }

func (a *sqlArgs) add(v any) string {
	a.values = append(a.values, v)
	return fmt.Sprintf("$%d", len(a.values))
}

func (s *Server) fetchQueuePage(ctx context.Context, queueName string, f *taskListFilter) (queuePage, error) {
	args := &sqlArgs{}
	order := "DESC"
	if f.newer {
		order = "ASC"
	}

	// Conditions on the runs table that are ranges over its primary key.
	var rangeConds []string
	if f.cursor != "" {
		if f.newer {
			rangeConds = append(rangeConds, "r.run_id > "+args.add(f.cursor)+"::uuid")
		} else {
			rangeConds = append(rangeConds, "r.run_id < "+args.add(f.cursor)+"::uuid")
		}
	}
	if f.after != nil {
		rangeConds = append(rangeConds,
			"r.run_id >= "+args.add(uuidV7Floor(*f.after))+"::uuid",
			"r.created_at >= "+args.add(*f.after))
	}
	if f.before != nil {
		rangeConds = append(rangeConds,
			"r.run_id < "+args.add(uuidV7Floor(f.before.Add(time.Millisecond)))+"::uuid",
			"r.created_at <= "+args.add(*f.before))
	}

	// The range conditions use the first placeholders, so their arguments
	// can be reused on their own below.
	rangeArgCount := len(args.values)

	// All other conditions.
	var conds []string
	if f.status != "" {
		conds = append(conds, "r.state = "+args.add(f.status))
	}
	if f.terminalOnly {
		conds = append(conds, "t.state = 'failed'", "r.run_id = t.last_attempt_run")
	}
	if f.taskName != "" {
		conds = append(conds, "t.task_name = "+args.add(f.taskName))
	}
	if f.taskID != "" {
		conds = append(conds, "r.task_id = "+args.add(f.taskID)+"::uuid")
	}
	if f.idExact != "" {
		p := args.add(f.idExact)
		conds = append(conds, fmt.Sprintf("(r.run_id = %[1]s::uuid OR r.task_id = %[1]s::uuid)", p))
	}

	matchSelect := "NULL::text, NULL::text"
	lateral := ""
	if f.text != "" {
		pat := args.add(likePattern(f.text))
		raw := args.add(f.text)
		lateral = "CROSS JOIN LATERAL (SELECT t.params::text AS params, coalesce(r.failure_reason::text, '') AS failure) m"
		conds = append(conds, fmt.Sprintf(`(t.task_name ILIKE %[1]s OR r.run_id::text ILIKE %[1]s
			OR t.task_id::text ILIKE %[1]s OR coalesce(r.claimed_by, '') ILIKE %[1]s
			OR m.params ILIKE %[1]s OR m.failure ILIKE %[1]s)`, pat))
		matchSelect = fmt.Sprintf(`
			CASE WHEN m.params ILIKE %[1]s THEN 'params' WHEN m.failure ILIKE %[1]s THEN 'failure' END,
			CASE
				WHEN m.params ILIKE %[1]s THEN substr(m.params, greatest(1, strpos(lower(m.params), lower(%[2]s)) - 48), char_length(%[2]s) + 96)
				WHEN m.failure ILIKE %[1]s THEN substr(m.failure, greatest(1, strpos(lower(m.failure), lower(%[2]s)) - 48), char_length(%[2]s) + 96)
			END`, pat, raw)
	}

	rtable := queueTable("r", queueName)
	ttable := queueTable("t", queueName)
	source := "absurd." + rtable + " r"
	allConds := append(append([]string{}, rangeConds...), conds...)
	if f.bounded() {
		inner := ""
		if len(rangeConds) > 0 {
			inner = "WHERE " + strings.Join(rangeConds, " AND ")
		}
		source = fmt.Sprintf("(SELECT * FROM absurd.%s r %s ORDER BY r.run_id %s LIMIT %s) r",
			rtable, inner, order, args.add(f.budget))
		allConds = conds
	}
	where := ""
	if len(allConds) > 0 {
		where = "WHERE " + strings.Join(allConds, " AND ")
	}

	query := fmt.Sprintf(`
		SELECT t.task_id::text, r.run_id::text, t.task_name, r.state, t.state, r.attempt, t.max_attempts,
		       r.created_at, r.started_at, r.completed_at, r.failed_at,
		       CASE WHEN isfinite(r.available_at) THEN r.available_at END,
		       r.claimed_by, r.wake_event, %s
		FROM %s
		JOIN absurd.%s t ON t.task_id = r.task_id
		%s
		%s
		ORDER BY r.run_id %s
		LIMIT %s
	`, matchSelect, source, ttable, lateral, where, order, args.add(f.limit+1))

	rows, err := s.db.QueryContext(ctx, query, args.values...)
	if err != nil {
		return queuePage{}, err
	}
	defer rows.Close()

	page := queuePage{}
	for rows.Next() {
		var item RunSummary
		var maxAttempts sql.NullInt64
		var startedAt, completedAt, failedAt, availableAt sql.NullTime
		var claimedBy, wakeEvent, matchField, match sql.NullString
		if err := rows.Scan(
			&item.TaskID, &item.RunID, &item.TaskName, &item.Status, &item.TaskStatus,
			&item.Attempt, &maxAttempts, &item.CreatedAt, &startedAt, &completedAt,
			&failedAt, &availableAt, &claimedBy, &wakeEvent, &matchField, &match,
		); err != nil {
			return queuePage{}, err
		}
		item.QueueName = queueName
		item.MaxAttempts = nullableInt(maxAttempts)
		item.StartedAt = nullableTime(startedAt)
		item.CompletedAt = nullableTime(completedAt)
		item.FailedAt = nullableTime(failedAt)
		item.AvailableAt = nullableTime(availableAt)
		item.WorkerID = nullableString(claimedBy)
		item.WakeEvent = nullableString(wakeEvent)
		item.MatchField = matchField.String
		item.Match = match.String
		page.items = append(page.items, item)
	}
	if err := rows.Err(); err != nil {
		return queuePage{}, err
	}

	if len(page.items) > f.limit {
		page.bound = page.items[f.limit].RunID
		return page, nil
	}
	if !f.bounded() {
		return page, nil
	}

	// Not enough matches in the scanned window.  If the window was full,
	// the result is complete only down to its last run.
	boundArgs := &sqlArgs{values: append([]any{}, args.values[:rangeArgCount]...)}
	boundWhere := ""
	if len(rangeConds) > 0 {
		boundWhere = "WHERE " + strings.Join(rangeConds, " AND ")
	}
	var lastScanned string
	err = s.db.QueryRowContext(ctx, fmt.Sprintf(
		`SELECT r.run_id::text FROM absurd.%s r %s ORDER BY r.run_id %s OFFSET %s LIMIT 1`,
		rtable, boundWhere, order, boundArgs.add(f.budget-1),
	), boundArgs.values...).Scan(&lastScanned)
	switch {
	case err == sql.ErrNoRows:
		return page, nil
	case err != nil:
		return queuePage{}, err
	}
	page.bound = lastScanned
	page.scanLimited = true
	return page, nil
}

// Task names for the filter, from the most recent runs of each queue (a
// DISTINCT over the whole task table would scan it).
type taskNamesCache = statsCache

const (
	taskNamesRecentRuns = 5000
	taskNamesTTL        = time.Minute
)

func (s *Server) handleTaskNames(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	queues, err := s.listQueueNames(ctx)
	if err != nil {
		writeQueryError(w, ctx, "task names", err)
		return
	}
	if queueFilter := strings.TrimSpace(r.URL.Query().Get("queue")); queueFilter != "" {
		selected := []string{}
		for _, name := range queues {
			if name == queueFilter {
				selected = append(selected, name)
			}
		}
		queues = selected
	}

	perQueue := make([][]string, len(queues))
	errs := fanOut(ctx, len(queues), s.queryLimit, func(ctx context.Context, i int) error {
		value, err := s.taskNames.get(ctx, "names:"+queues[i], taskNamesTTL, func(ctx context.Context) (any, error) {
			return s.recentTaskNames(ctx, queues[i])
		})
		if err == nil {
			perQueue[i] = value.([]string)
		}
		return err
	})
	names := map[string]struct{}{}
	for i, err := range errs {
		if err != nil {
			log.Printf("task names: queue %s: %v", queues[i], err)
			continue
		}
		for _, name := range perQueue[i] {
			names[name] = struct{}{}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"names": sortedStrings(names)})
}

func (s *Server) recentTaskNames(ctx context.Context, queueName string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT DISTINCT t.task_name
		FROM (SELECT task_id FROM absurd.%s ORDER BY run_id DESC LIMIT $1) r
		JOIN absurd.%s t ON t.task_id = r.task_id
		WHERE t.task_name <> ''
	`, queueTable("r", queueName), queueTable("t", queueName)), taskNamesRecentRuns)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	names := []string{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

// handleLookup resolves a task or run ID to where it lives, for "jump to ID".
func (s *Server) handleLookup(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(strings.TrimSpace(r.URL.Query().Get("id")))
	if err != nil {
		writeError(w, http.StatusBadRequest, "id must be a UUID")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	found, err := s.locateID(ctx, id.String())
	if err != nil {
		writeQueryError(w, ctx, "lookup", err)
		return
	}
	if found == nil {
		found = []locatedID{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"matches": found})
}
