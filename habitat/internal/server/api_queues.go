package server

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/lib/pq"
)

// QueueStats summarizes the health of one queue.
//
// Counting tasks with COUNT(*) scans the whole table, which does not scale to
// queues with millions of finished tasks.  So the stats are assembled from
// cheap queries instead:
//
//   - active runs (pending, running, sleeping) are counted exactly through the
//     (state, available_at) index on the runs table; there are few of them,
//     and they are what operators act on.
//   - finished tasks are counted exactly while the task table is small, and
//     estimated from the planner statistics (pg_class.reltuples and the
//     pg_stats histogram of the state column) once it is large.
//   - recent activity comes from a primary key range scan of the runs table,
//     as run IDs are UUIDv7 and thus ordered by creation time.
type QueueStats struct {
	queueInfo

	Pending       int64      `json:"pending"`
	Ready         int64      `json:"ready"`
	Running       int64      `json:"running"`
	Sleeping      int64      `json:"sleeping"`
	OldestReadyAt *time.Time `json:"oldestReadyAt,omitempty"`

	Completed     int64 `json:"completed"`
	Failed        int64 `json:"failed"`
	Cancelled     int64 `json:"cancelled"`
	Total         int64 `json:"total"`
	CountsExact   bool  `json:"countsExact"`
	TaskTableSize int64 `json:"taskTableBytes"`

	Activity *Activity `json:"activity,omitempty"`
	Error    string    `json:"error,omitempty"`
}

// Activity counts the runs created in a recent window, by their current state.
type Activity struct {
	WindowSeconds int              `json:"windowSeconds"`
	BucketSeconds int              `json:"bucketSeconds"`
	Buckets       []ActivityBucket `json:"buckets"`
	Sampled       bool             `json:"sampled"`
	Created       int64            `json:"created"`
	Completed     int64            `json:"completed"`
	Failed        int64            `json:"failed"`
}

type ActivityBucket struct {
	Start time.Time `json:"start"`
	// Estimated buckets were too busy to count; their numbers are
	// extrapolated from a sample.
	Estimated bool  `json:"estimated,omitempty"`
	Completed int64 `json:"completed"`
	Failed    int64 `json:"failed"`
	Cancelled int64 `json:"cancelled"`
	Active    int64 `json:"active"`
}

type activityWindow struct {
	window, bucket time.Duration
	scanLimit      int
}

var (
	activityHour = activityWindow{window: time.Hour, bucket: 5 * time.Minute, scanLimit: 120_000}
	activityDay  = activityWindow{window: 24 * time.Hour, bucket: time.Hour, scanLimit: 480_000}
)

// exactCountMaxBytes is the task table size up to which finished tasks are
// counted exactly instead of estimated.
const exactCountMaxBytes = 48 << 20

const statsTTL = 5 * time.Second

func (s *Server) handleQueues(w http.ResponseWriter, r *http.Request) {
	value, err := s.stats.get(r.Context(), "all", statsTTL, func(ctx context.Context) (any, error) {
		queues, err := s.listQueues(ctx)
		if err != nil {
			return nil, err
		}
		stats := make([]QueueStats, len(queues))
		fanOut(ctx, len(queues), s.queryLimit, func(ctx context.Context, i int) error {
			stats[i] = s.queueStats(ctx, queues[i], activityHour)
			return nil
		})
		return map[string]any{"queues": stats, "generatedAt": time.Now().UTC()}, nil
	})
	if err != nil {
		writeQueryError(w, r.Context(), "queues", err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}

func (s *Server) handleQueue(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("queue")
	window := activityHour
	if r.URL.Query().Get("window") == "24h" {
		window = activityDay
	}
	key := fmt.Sprintf("queue:%s:%d", name, window.window)
	value, err := s.stats.get(r.Context(), key, statsTTL, func(ctx context.Context) (any, error) {
		info, ok, err := s.lookupQueue(ctx, name)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, errNotFound
		}
		stats := s.queueStats(ctx, info, window)
		return map[string]any{"queue": stats, "generatedAt": time.Now().UTC()}, nil
	})
	if err != nil {
		writeQueryError(w, r.Context(), "queue", err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}

func (s *Server) queueStats(ctx context.Context, info queueInfo, window activityWindow) QueueStats {
	stats := QueueStats{queueInfo: info}
	if err := s.activeCounts(ctx, &stats); err != nil {
		log.Printf("queue stats: active counts for %s: %v", info.Name, err)
		stats.Error = "failed to count active tasks"
		return stats
	}
	if err := s.finishedCounts(ctx, &stats); err != nil {
		log.Printf("queue stats: finished counts for %s: %v", info.Name, err)
		stats.Error = "failed to count finished tasks"
	}
	activity, err := s.queueActivity(ctx, info.Name, window)
	if err != nil {
		log.Printf("queue stats: activity for %s: %v", info.Name, err)
	} else {
		stats.Activity = activity
	}
	return stats
}

func (s *Server) activeCounts(ctx context.Context, stats *QueueStats) error {
	query := fmt.Sprintf(`
		SELECT
			count(*) FILTER (WHERE state = 'pending'),
			count(*) FILTER (WHERE state = 'pending' AND available_at <= now()),
			count(*) FILTER (WHERE state = 'running'),
			count(*) FILTER (WHERE state = 'sleeping'),
			min(available_at) FILTER (WHERE state = 'pending' AND available_at <= now())
		FROM absurd.%s
		WHERE state IN ('pending', 'running', 'sleeping')
	`, queueTable("r", stats.Name))
	var oldest sql.NullTime
	if err := s.db.QueryRowContext(ctx, query).Scan(
		&stats.Pending, &stats.Ready, &stats.Running, &stats.Sleeping, &oldest,
	); err != nil {
		return err
	}
	stats.OldestReadyAt = nullableTime(oldest)
	return nil
}

func (s *Server) finishedCounts(ctx context.Context, stats *QueueStats) error {
	regclass := "absurd." + queueTable("t", stats.Name)

	// Partitioned queues keep their rows (and statistics) in the leaf
	// partitions; for plain tables the partition tree is the table itself.
	var size int64
	var reltuples float64
	err := s.db.QueryRowContext(ctx, leafTablesCTE+`
		SELECT coalesce(sum(pg_relation_size(c.oid)), 0)::bigint,
		       coalesce(sum(greatest(c.reltuples, 0)), 0)::float8
		FROM leaves l
		JOIN pg_class c ON c.oid = l.relid
	`, regclass).Scan(&size, &reltuples)
	if err != nil {
		return err
	}
	stats.TaskTableSize = size

	if size <= exactCountMaxBytes || reltuples <= 0 {
		stats.CountsExact = true
		return s.db.QueryRowContext(ctx, fmt.Sprintf(`
			SELECT count(*),
			       count(*) FILTER (WHERE state = 'completed'),
			       count(*) FILTER (WHERE state = 'failed'),
			       count(*) FILTER (WHERE state = 'cancelled')
			FROM absurd.%s
		`, queueTable("t", stats.Name))).Scan(&stats.Total, &stats.Completed, &stats.Failed, &stats.Cancelled)
	}

	stats.Total = int64(reltuples)
	rows, err := s.db.QueryContext(ctx, leafTablesCTE+`
		SELECT v.state, sum(c.reltuples * v.freq)::float8
		FROM leaves l
		JOIN pg_class c ON c.oid = l.relid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_stats st
		  ON st.schemaname = n.nspname AND st.tablename = c.relname
		 AND st.attname = 'state' AND NOT st.inherited
		CROSS JOIN LATERAL unnest(st.most_common_vals::text::text[], st.most_common_freqs) AS v(state, freq)
		WHERE c.reltuples > 0
		GROUP BY v.state
	`, regclass)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var state string
		var estimate float64
		if err := rows.Scan(&state, &estimate); err != nil {
			return err
		}
		switch state {
		case "completed":
			stats.Completed = int64(estimate)
		case "failed":
			stats.Failed = int64(estimate)
		case "cancelled":
			stats.Cancelled = int64(estimate)
		}
	}
	return rows.Err()
}

// leafTablesCTE lists the tables that hold the rows of the relation named by
// $1: the leaf partitions of a partitioned table, or the table itself.
const leafTablesCTE = `
	WITH target AS (SELECT to_regclass($1) AS oid),
	leaves AS (
		SELECT pt.relid FROM target, pg_partition_tree(target.oid) pt WHERE pt.isleaf
		UNION
		SELECT c.oid FROM target JOIN pg_class c ON c.oid = target.oid WHERE c.relkind = 'r'
	)
`

func (s *Server) queueActivity(ctx context.Context, queueName string, window activityWindow) (*Activity, error) {
	now := time.Now().UTC()
	bucketCount := int(window.window / window.bucket)
	// Align buckets to wall clock boundaries so that they do not shift on
	// every refresh.
	end := now.Truncate(window.bucket).Add(window.bucket)
	start := end.Add(-time.Duration(bucketCount) * window.bucket)

	// Each bucket is a run ID range (run IDs are UUIDv7), counted with its
	// own capped index range scan.  A bucket that reaches the cap is
	// extrapolated from the share of its time span the sample covered, so
	// busy queues get estimates rather than gaps.
	perBucket := max(1, window.scanLimit/bucketCount)
	lows := make([]string, bucketCount)
	highs := make([]string, bucketCount)
	for i := range bucketCount {
		lows[i] = uuidV7Floor(start.Add(time.Duration(i) * window.bucket))
		highs[i] = uuidV7Floor(start.Add(time.Duration(i+1) * window.bucket))
	}

	query := fmt.Sprintf(`
		SELECT b.i::int - 1, x.state, count(*), max(x.created_at)
		FROM unnest($1::uuid[], $2::uuid[]) WITH ORDINALITY AS b(lo, hi, i)
		CROSS JOIN LATERAL (
			SELECT r.state, r.created_at
			FROM absurd.%s r
			WHERE r.run_id >= b.lo AND r.run_id < b.hi
			ORDER BY r.run_id
			LIMIT $3
		) x
		GROUP BY 1, 2
	`, queueTable("r", queueName))

	rows, err := s.db.QueryContext(ctx, query, pq.Array(lows), pq.Array(highs), perBucket)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type stateCount struct {
		state string
		count int64
	}
	counts := make([][]stateCount, bucketCount)
	latest := make([]time.Time, bucketCount)
	for rows.Next() {
		var bucket int
		var sc stateCount
		var maxCreated time.Time
		if err := rows.Scan(&bucket, &sc.state, &sc.count, &maxCreated); err != nil {
			return nil, err
		}
		if bucket < 0 || bucket >= bucketCount {
			continue
		}
		counts[bucket] = append(counts[bucket], sc)
		if maxCreated.After(latest[bucket]) {
			latest[bucket] = maxCreated
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	activity := &Activity{
		WindowSeconds: int(window.window.Seconds()),
		BucketSeconds: int(window.bucket.Seconds()),
		Buckets:       make([]ActivityBucket, bucketCount),
	}
	for i := range activity.Buckets {
		bucketStart := start.Add(time.Duration(i) * window.bucket)
		b := &activity.Buckets[i]
		b.Start = bucketStart
		var total int64
		for _, sc := range counts[i] {
			total += sc.count
		}
		scale := 1.0
		if total >= int64(perBucket) {
			b.Estimated = true
			activity.Sampled = true
			bucketEnd := bucketStart.Add(window.bucket)
			if now.Before(bucketEnd) {
				bucketEnd = now
			}
			if covered := latest[i].Sub(bucketStart); covered > 0 && bucketEnd.After(latest[i]) {
				scale = float64(bucketEnd.Sub(bucketStart)) / float64(covered)
			}
		}
		for _, sc := range counts[i] {
			n := int64(float64(sc.count)*scale + 0.5)
			activity.Created += n
			switch sc.state {
			case "completed":
				b.Completed += n
				activity.Completed += n
			case "failed":
				b.Failed += n
				activity.Failed += n
			case "cancelled":
				b.Cancelled += n
			default:
				b.Active += n
			}
		}
	}
	return activity, nil
}

// statsCache shares expensive results between concurrent and repeated
// requests: several open dashboards refreshing every few seconds cause one
// round of queries, not one per dashboard.
type statsCache struct {
	mu      sync.Mutex
	entries map[string]*statsEntry
}

type statsEntry struct {
	done    chan struct{}
	value   any
	err     error
	expires time.Time
}

// invalidate drops all cached results, after an action changed task states.
func (c *statsCache) invalidate() {
	c.mu.Lock()
	c.entries = nil
	c.mu.Unlock()
}

func (c *statsCache) get(ctx context.Context, key string, ttl time.Duration, compute func(context.Context) (any, error)) (any, error) {
	c.mu.Lock()
	if c.entries == nil {
		c.entries = map[string]*statsEntry{}
	}
	entry, ok := c.entries[key]
	if ok {
		select {
		case <-entry.done:
			if time.Now().After(entry.expires) || entry.err != nil {
				ok = false
			}
		default:
		}
	}
	if !ok {
		entry = &statsEntry{done: make(chan struct{})}
		c.entries[key] = entry
		go func() {
			// Detached from the request: a client navigating away must not
			// fail the computation for everyone else waiting on it.
			computeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			entry.value, entry.err = compute(computeCtx)
			entry.expires = time.Now().Add(ttl)
			close(entry.done)
		}()
	}
	c.mu.Unlock()

	select {
	case <-entry.done:
		return entry.value, entry.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
