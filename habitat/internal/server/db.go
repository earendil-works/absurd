package server

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lib/pq"
)

// queueInfo is one row of absurd.queues.  The row is read through to_jsonb so
// that Habitat keeps working against older schema versions that lack some of
// the policy columns.
type queueInfo struct {
	Name               string     `json:"queueName"`
	CreatedAt          *time.Time `json:"createdAt,omitempty"`
	StorageMode        string     `json:"storageMode,omitempty"`
	DefaultPartition   string     `json:"defaultPartition,omitempty"`
	PartitionLookahead string     `json:"partitionLookahead,omitempty"`
	PartitionLookback  string     `json:"partitionLookback,omitempty"`
	CleanupTTL         string     `json:"cleanupTtl,omitempty"`
	CleanupLimit       *int64     `json:"cleanupLimit,omitempty"`
	DetachMode         string     `json:"detachMode,omitempty"`
	DetachMinAge       string     `json:"detachMinAge,omitempty"`
}

type queueRow struct {
	QueueName          string          `json:"queue_name"`
	CreatedAt          *time.Time      `json:"created_at"`
	StorageMode        string          `json:"storage_mode"`
	DefaultPartition   string          `json:"default_partition"`
	PartitionLookahead string          `json:"partition_lookahead"`
	PartitionLookback  string          `json:"partition_lookback"`
	CleanupTTL         string          `json:"cleanup_ttl"`
	CleanupLimit       json.RawMessage `json:"cleanup_limit"`
	DetachMode         string          `json:"detach_mode"`
	DetachMinAge       string          `json:"detach_min_age"`
}

const queueRegistryTTL = 5 * time.Second

// queueRegistry caches the list of queues for a few seconds.  Nearly every API
// call needs it, and it changes rarely.
type queueRegistry struct {
	mu        sync.Mutex
	queues    []queueInfo
	expiresAt time.Time
}

func (s *Server) listQueues(ctx context.Context) ([]queueInfo, error) {
	s.queues.mu.Lock()
	defer s.queues.mu.Unlock()
	if s.queues.queues != nil && time.Now().Before(s.queues.expiresAt) {
		return s.queues.queues, nil
	}

	rows, err := s.db.QueryContext(ctx, `SELECT to_jsonb(q) FROM absurd.queues q ORDER BY q.queue_name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	queues := make([]queueInfo, 0)
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var row queueRow
		if err := json.Unmarshal(raw, &row); err != nil {
			return nil, fmt.Errorf("decode queue row: %w", err)
		}
		if row.QueueName == "" {
			continue
		}
		info := queueInfo{
			Name:               row.QueueName,
			CreatedAt:          row.CreatedAt,
			StorageMode:        row.StorageMode,
			DefaultPartition:   row.DefaultPartition,
			PartitionLookahead: row.PartitionLookahead,
			PartitionLookback:  row.PartitionLookback,
			CleanupTTL:         row.CleanupTTL,
			DetachMode:         row.DetachMode,
			DetachMinAge:       row.DetachMinAge,
		}
		if len(row.CleanupLimit) > 0 {
			if v, err := strconv.ParseInt(string(row.CleanupLimit), 10, 64); err == nil {
				info.CleanupLimit = &v
			}
		}
		queues = append(queues, info)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	s.queues.queues = queues
	s.queues.expiresAt = time.Now().Add(queueRegistryTTL)
	return queues, nil
}

func (s *Server) listQueueNames(ctx context.Context) ([]string, error) {
	queues, err := s.listQueues(ctx)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(queues))
	for _, q := range queues {
		names = append(names, q.Name)
	}
	return names, nil
}

func (s *Server) lookupQueue(ctx context.Context, name string) (queueInfo, bool, error) {
	queues, err := s.listQueues(ctx)
	if err != nil {
		return queueInfo{}, false, err
	}
	for _, q := range queues {
		if q.Name == name {
			return q, true, nil
		}
	}
	return queueInfo{}, false, nil
}

// locateID finds which queue holds a task or run with the given ID.  It checks
// every queue in a single round trip, each probe being a primary key (or
// task_id index) lookup.
type locatedID struct {
	Kind      string `json:"kind"`
	QueueName string `json:"queueName"`
	TaskID    string `json:"taskId"`
	RunID     string `json:"runId,omitempty"`
}

func (s *Server) locateID(ctx context.Context, id string, kinds ...string) ([]locatedID, error) {
	queues, err := s.listQueueNames(ctx)
	if err != nil {
		return nil, err
	}
	if len(queues) == 0 {
		return nil, nil
	}
	wantTask, wantRun := len(kinds) == 0, len(kinds) == 0
	for _, k := range kinds {
		switch k {
		case "task":
			wantTask = true
		case "run":
			wantRun = true
		}
	}

	parts := make([]string, 0, len(queues)*2)
	for _, q := range queues {
		lit := pq.QuoteLiteral(q)
		if wantTask {
			parts = append(parts, fmt.Sprintf(
				`(SELECT 'task', %s, task_id::text, NULL::text FROM absurd.%s WHERE task_id = $1)`,
				lit, queueTable("t", q)))
		}
		if wantRun {
			parts = append(parts, fmt.Sprintf(
				`(SELECT 'run', %s, task_id::text, run_id::text FROM absurd.%s WHERE run_id = $1)`,
				lit, queueTable("r", q)))
		}
	}

	rows, err := s.db.QueryContext(ctx, strings.Join(parts, " UNION ALL ")+" LIMIT 10", id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []locatedID
	for rows.Next() {
		var item locatedID
		var runID sql.NullString
		if err := rows.Scan(&item.Kind, &item.QueueName, &item.TaskID, &runID); err != nil {
			return nil, err
		}
		item.RunID = runID.String
		result = append(result, item)
	}
	return result, rows.Err()
}

// resolveQueueForID uses the queue hint when given and valid, and otherwise
// searches every queue for the ID.
func (s *Server) resolveQueueForID(ctx context.Context, hint, id, kind string) (string, error) {
	if hint != "" {
		if _, ok, err := s.lookupQueue(ctx, hint); err != nil {
			return "", err
		} else if ok {
			return hint, nil
		}
		return "", errNotFound
	}
	found, err := s.locateID(ctx, id, kind)
	if err != nil {
		return "", err
	}
	if len(found) == 0 {
		return "", errNotFound
	}
	return found[0].QueueName, nil
}

var errNotFound = errors.New("not found")

func queueTable(prefix, queueName string) string {
	return pq.QuoteIdentifier(prefix + "_" + queueName)
}

// uuidV7Floor returns the smallest UUIDv7 that can be generated at t.  Absurd
// generates task and run IDs as UUIDv7, so the primary key order is creation
// order, and time ranges translate into primary key ranges.  That turns
// filters on created_at, which has no index, into index range scans, and lets
// partitioned queues prune partitions.
func uuidV7Floor(t time.Time) string {
	ms := t.UnixMilli()
	if ms < 0 {
		ms = 0
	}
	if ms > 1<<48-1 {
		ms = 1<<48 - 1
	}
	var b [16]byte
	for i := 0; i < 6; i++ {
		b[i] = byte(ms >> (8 * (5 - i)))
	}
	return formatUUID(b)
}

func formatUUID(b [16]byte) string {
	var buf [36]byte
	hex.Encode(buf[0:8], b[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], b[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], b[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], b[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:], b[10:])
	return string(buf[:])
}

// fanOut runs fn for every index in [0, n) with at most limit calls in flight.
// It returns one error per index.
func fanOut(ctx context.Context, n, limit int, fn func(ctx context.Context, i int) error) []error {
	errs := make([]error, n)
	if n == 0 {
		return errs
	}
	if limit <= 0 || limit > n {
		limit = n
	}
	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			for j := i; j < n; j++ {
				errs[j] = ctx.Err()
			}
			wg.Wait()
			return errs
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			errs[i] = fn(ctx, i)
		}(i)
	}
	wg.Wait()
	return errs
}

func isContextError(err error, ctx context.Context) bool {
	if err != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
		return true
	}
	ctxErr := ctx.Err()
	return errors.Is(ctxErr, context.DeadlineExceeded) || errors.Is(ctxErr, context.Canceled)
}

// writeQueryError maps database and context errors to API responses.
func writeQueryError(w http.ResponseWriter, ctx context.Context, what string, err error) {
	switch {
	case errors.Is(err, errNotFound):
		writeError(w, http.StatusNotFound, what+" not found")
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		writeError(w, http.StatusGatewayTimeout, what+" query timed out; narrow the filters or the time range")
	case isContextError(err, ctx):
		writeError(w, http.StatusServiceUnavailable, what+" query canceled")
	default:
		log.Printf("%s query failed: %v", what, err)
		writeError(w, http.StatusInternalServerError, "failed to query "+what)
	}
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, fmt.Sprintf("encode json: %v", err), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(data)
	_, _ = w.Write([]byte("\n"))
}

func parsePositiveInt(value string, fallback int) int {
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return parsed
}

func parseOptionalTime(value string) *time.Time {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, value); err == nil {
			return &t
		}
	}
	return nil
}

func nullableTime(v sql.NullTime) *time.Time {
	if !v.Valid {
		return nil
	}
	t := v.Time
	return &t
}

func nullableString(v sql.NullString) *string {
	if !v.Valid {
		return nil
	}
	s := v.String
	return &s
}

func nullableInt(v sql.NullInt64) *int64 {
	if !v.Valid {
		return nil
	}
	i := v.Int64
	return &i
}

func nullableJSON(v []byte) json.RawMessage {
	if len(v) == 0 {
		return nil
	}
	return json.RawMessage(v)
}

func sortedStrings(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// likePattern escapes a user supplied substring for ILIKE.
func likePattern(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return "%" + r.Replace(s) + "%"
}
