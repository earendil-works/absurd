package server

import (
	"compress/gzip"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"habitat/internal/config"
	"habitat/internal/web"
)

// Server exposes the HTTP API and static UI.
type Server struct {
	cfg config.Config
	db  *sql.DB

	queues     queueRegistry
	stats      statsCache
	taskNames  taskNamesCache
	queryLimit int

	staticHandler http.Handler
	indexHTML     []byte

	mux http.Handler
}

// New constructs a Server instance.
func New(cfg config.Config, db *sql.DB) (*Server, error) {
	s := &Server{
		cfg:        cfg,
		db:         db,
		queryLimit: 4,
	}
	if cfg.MaxDBConns > 0 {
		s.queryLimit = max(1, cfg.MaxDBConns/2)
	}

	staticFS, err := web.StaticFS()
	switch {
	case err == nil:
		s.staticHandler = http.FileServer(http.FS(staticFS))
	case errors.Is(err, fs.ErrNotExist):
		log.Printf("warning: no static assets found; run `npm run build` before building binaries")
		s.staticHandler = http.NotFoundHandler()
	default:
		return nil, fmt.Errorf("load static assets: %w", err)
	}

	if index, err := web.IndexHTML(); err == nil {
		s.indexHTML = index
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("load index html: %w", err)
	}

	s.mux = s.withBasePath(s.routes())
	return s, nil
}

// Run starts the HTTP server until the context is cancelled.
func (s *Server) Run(ctx context.Context) error {
	httpServer := &http.Server{
		Addr:              s.cfg.ListenAddress,
		Handler:           s.withLogging(s.mux),
		ReadHeaderTimeout: 10 * time.Second,
	}

	listener, err := net.Listen("tcp", s.cfg.ListenAddress)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", s.cfg.ListenAddress, err)
	}
	if s.cfg.BasePath == "" {
		log.Printf("dashboard listening on %s", listener.Addr())
	} else {
		log.Printf("dashboard listening on %s (base path %s)", listener.Addr(), s.cfg.BasePath)
	}

	errCh := make(chan error, 1)
	go func() {
		if err := httpServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shutdown server: %w", err)
		}
		return nil
	case err := <-errCh:
		return err
	}
}

func (s *Server) withLogging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ww := &responseWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(ww, r)
		if strings.Contains(r.URL.Path, "/_static/") && ww.status < 400 {
			return
		}
		log.Printf("%s %s -> %d (%s)", r.Method, r.URL.Path, ww.status, time.Since(start).Round(time.Microsecond))
	})
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/_healthz", s.handleHealthz)
	mux.Handle("/_static/", http.StripPrefix("/_static/", withStaticCaching(s.staticHandler)))

	mux.HandleFunc("GET /api/config", s.handleConfig)
	mux.HandleFunc("GET /api/queues", s.handleQueues)
	mux.HandleFunc("GET /api/queues/{queue}", s.handleQueue)
	mux.HandleFunc("GET /api/tasks", s.handleTasks)
	mux.HandleFunc("GET /api/tasks/{taskId}", s.handleTaskDetail)
	mux.HandleFunc("GET /api/tasks/{taskId}/checkpoints", s.handleCheckpointState)
	mux.HandleFunc("POST /api/tasks/retry", s.handleRetryTask)
	mux.HandleFunc("POST /api/tasks/cancel", s.handleCancelTask)
	mux.HandleFunc("GET /api/runs/{runId}", s.handleRunDetail)
	mux.HandleFunc("GET /api/task-names", s.handleTaskNames)
	mux.HandleFunc("GET /api/lookup", s.handleLookup)
	mux.HandleFunc("GET /api/events", s.handleEvents)
	mux.HandleFunc("GET /api/event", s.handleEventDetail)
	mux.HandleFunc("/api/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "no such endpoint")
	})

	mux.HandleFunc("/", s.handleIndex)
	return withCompression(mux)
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	if err := s.db.PingContext(r.Context()); err != nil {
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// withStaticCaching marks content-hashed bundle files as immutable.
func withStaticCaching(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "assets/") {
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		} else {
			w.Header().Set("Cache-Control", "no-cache")
		}
		next.ServeHTTP(w, r)
	})
}

var gzipWriters = sync.Pool{New: func() any {
	w, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
	return w
}}

// withCompression gzips compressible responses for clients that accept it.
// Task payloads, checkpoints, and the bundle compress very well.
func withCompression(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") || r.Method == http.MethodHead || r.Header.Get("Range") != "" {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Add("Vary", "Accept-Encoding")
		gw := &gzipResponseWriter{ResponseWriter: w}
		defer gw.Close()
		next.ServeHTTP(gw, r)
	})
}

type gzipResponseWriter struct {
	http.ResponseWriter
	gz          *gzip.Writer
	decided     bool
	compressing bool
}

func (w *gzipResponseWriter) WriteHeader(status int) {
	if !w.decided {
		w.decided = true
		h := w.Header()
		ct := h.Get("Content-Type")
		compressible := strings.HasPrefix(ct, "application/json") ||
			strings.HasPrefix(ct, "text/") ||
			strings.HasPrefix(ct, "application/javascript") ||
			strings.HasPrefix(ct, "image/svg")
		if compressible && h.Get("Content-Encoding") == "" && status != http.StatusNoContent && status != http.StatusNotModified {
			w.compressing = true
			h.Del("Content-Length")
			h.Set("Content-Encoding", "gzip")
			w.gz = gzipWriters.Get().(*gzip.Writer)
			w.gz.Reset(w.ResponseWriter)
		}
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *gzipResponseWriter) Write(b []byte) (int, error) {
	if !w.decided {
		if w.Header().Get("Content-Type") == "" {
			w.Header().Set("Content-Type", http.DetectContentType(b))
		}
		w.WriteHeader(http.StatusOK)
	}
	if w.compressing {
		return w.gz.Write(b)
	}
	return w.ResponseWriter.Write(b)
}

func (w *gzipResponseWriter) Close() {
	if w.gz != nil {
		_ = w.gz.Close()
		gzipWriters.Put(w.gz)
		w.gz = nil
	}
}

func (s *Server) withBasePath(next http.Handler) http.Handler {
	if s.cfg.BasePath == "" {
		return next
	}

	basePath := s.cfg.BasePath
	withSlash := basePath + "/"

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestPath := r.URL.Path
		switch {
		case requestPath == basePath:
			redirectURL := cloneURL(r)
			publicBasePath := s.publicBasePath(r)
			if publicBasePath == "" {
				publicBasePath = basePath
			}
			redirectURL.Path = publicBasePath + "/"
			http.Redirect(w, r, redirectURL.String(), http.StatusPermanentRedirect)
			return
		case requestPath == withSlash:
			forwarded := r.Clone(r.Context())
			forwarded.URL = cloneURL(r)
			forwarded.URL.Path = "/"
			next.ServeHTTP(w, forwarded)
			return
		case !strings.HasPrefix(requestPath, withSlash):
			http.NotFound(w, r)
			return
		default:
			forwarded := r.Clone(r.Context())
			forwarded.URL = cloneURL(r)
			stripped := strings.TrimPrefix(requestPath, basePath)
			if stripped == "" {
				stripped = "/"
			}
			forwarded.URL.Path = stripped
			forwarded.URL.RawPath = ""
			next.ServeHTTP(w, forwarded)
			return
		}
	})
}

func cloneURL(r *http.Request) *url.URL {
	if r.URL == nil {
		return &url.URL{}
	}
	cloned := *r.URL
	return &cloned
}

type responseWriter struct {
	http.ResponseWriter
	status int
}

func (w *responseWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}
