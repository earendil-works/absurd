package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

type retryTaskRequest struct {
	TaskID        string `json:"taskId"`
	QueueName     string `json:"queueName"`
	SpawnNewTask  bool   `json:"spawnNewTask"`
	MaxAttempts   *int   `json:"maxAttempts,omitempty"`
	ExtraAttempts *int   `json:"extraAttempts,omitempty"`
}

type retryTaskResponse struct {
	TaskID    string `json:"taskId"`
	RunID     string `json:"runId"`
	Attempt   int    `json:"attempt"`
	Created   bool   `json:"created"`
	QueueName string `json:"queueName"`
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, into any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return false
	}
	return true
}

// validateTaskTarget checks the task and queue of an action request.
func (s *Server) validateTaskTarget(w http.ResponseWriter, ctx context.Context, taskID, queueName string) (string, bool) {
	if strings.TrimSpace(taskID) == "" {
		writeError(w, http.StatusBadRequest, "taskId is required")
		return "", false
	}
	if strings.TrimSpace(queueName) == "" {
		writeError(w, http.StatusBadRequest, "queueName is required")
		return "", false
	}
	parsed, err := uuid.Parse(taskID)
	if err != nil {
		writeError(w, http.StatusBadRequest, "taskId must be a valid UUID")
		return "", false
	}
	if err := s.ensureQueueExists(ctx, queueName); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeError(w, http.StatusNotFound, "queue not found")
		} else {
			writeError(w, http.StatusInternalServerError, "failed to validate queue")
		}
		return "", false
	}
	return parsed.String(), true
}

func (s *Server) ensureQueueExists(ctx context.Context, queueName string) error {
	var name string
	return s.db.QueryRowContext(ctx, `SELECT queue_name FROM absurd.queues WHERE queue_name = $1`, queueName).Scan(&name)
}

func (s *Server) handleRetryTask(w http.ResponseWriter, r *http.Request) {
	var request retryTaskRequest
	if !decodeJSONBody(w, r, &request) {
		return
	}
	if request.MaxAttempts != nil && *request.MaxAttempts < 1 {
		writeError(w, http.StatusBadRequest, "maxAttempts must be >= 1")
		return
	}
	if request.ExtraAttempts != nil && *request.ExtraAttempts < 1 {
		writeError(w, http.StatusBadRequest, "extraAttempts must be >= 1")
		return
	}
	if request.SpawnNewTask && request.ExtraAttempts != nil {
		writeError(w, http.StatusBadRequest, "extraAttempts cannot be used when spawnNewTask is true")
		return
	}
	if !request.SpawnNewTask && request.MaxAttempts != nil {
		writeError(w, http.StatusBadRequest, "maxAttempts cannot be used when spawnNewTask is false; use extraAttempts")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	taskID, ok := s.validateTaskTarget(w, ctx, request.TaskID, request.QueueName)
	if !ok {
		return
	}

	options := map[string]any{}
	if request.SpawnNewTask {
		options["spawn_new"] = true
		if request.MaxAttempts != nil {
			options["max_attempts"] = *request.MaxAttempts
		}
	} else if request.ExtraAttempts != nil {
		var attempts int
		err := s.db.QueryRowContext(ctx, fmt.Sprintf(
			`SELECT attempts FROM absurd.%s WHERE task_id = $1 LIMIT 1`, queueTable("t", request.QueueName),
		), taskID).Scan(&attempts)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				writeError(w, http.StatusNotFound, "task not found in queue")
				return
			}
			writeError(w, http.StatusInternalServerError, "failed to load current task attempts")
			return
		}
		options["max_attempts"] = attempts + *request.ExtraAttempts
	}

	optionsJSON, err := json.Marshal(options)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to encode retry options")
		return
	}

	var response retryTaskResponse
	err = s.db.QueryRowContext(ctx,
		`SELECT task_id, run_id, attempt, created FROM absurd.retry_task($1, $2, $3::jsonb)`,
		request.QueueName, taskID, string(optionsJSON),
	).Scan(&response.TaskID, &response.RunID, &response.Attempt, &response.Created)
	if err != nil {
		var pqErr *pq.Error
		if errors.As(err, &pqErr) {
			writeError(w, http.StatusBadRequest, pqErr.Message)
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to retry task")
		return
	}
	response.QueueName = request.QueueName
	s.stats.invalidate()
	writeJSON(w, http.StatusOK, response)
}

type cancelTaskRequest struct {
	TaskID    string `json:"taskId"`
	QueueName string `json:"queueName"`
}

func (s *Server) handleCancelTask(w http.ResponseWriter, r *http.Request) {
	var request cancelTaskRequest
	if !decodeJSONBody(w, r, &request) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	taskID, ok := s.validateTaskTarget(w, ctx, request.TaskID, request.QueueName)
	if !ok {
		return
	}
	if _, err := s.db.ExecContext(ctx, `SELECT absurd.cancel_task($1, $2)`, request.QueueName, taskID); err != nil {
		var pqErr *pq.Error
		if errors.As(err, &pqErr) {
			writeError(w, http.StatusBadRequest, pqErr.Message)
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to cancel task")
		return
	}
	s.stats.invalidate()
	writeJSON(w, http.StatusOK, map[string]any{"taskId": taskID, "queueName": request.QueueName, "cancelled": true})
}
