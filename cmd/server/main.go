package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/user-vm/go-analytics/internal/analytics"
	"github.com/user-vm/go-analytics/internal/cache"
	"github.com/user-vm/go-analytics/internal/metrics"
)

type Event struct {
	Timestamp int64   `json:"timestamp"`
	CPU       float64 `json:"cpu"`
	RPS       float64 `json:"rps"`
}

type Config struct {
	Addr      string
	RedisAddr string
	Window    int
	Threshold float64
	Workers   int
	QueueSize int
}

func LoadConfig() Config {
	return Config{
		Addr:      env("ADDR", ":8080"),
		RedisAddr: os.Getenv("REDIS_ADDR"),
		Window:    envInt("WINDOW_SIZE", analytics.DefaultWindow),
		Threshold: envFloat("THRESHOLD", analytics.DefaultThreshold),
		Workers:   envInt("WORKERS", 4),
		QueueSize: envInt("QUEUE_SIZE", 4096),
	}
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envFloat(key string, def float64) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

type Server struct {
	analyzer      *analytics.Analyzer
	cache         *cache.Cache
	col           *metrics.Collector
	reg           *prometheus.Registry
	events        chan Event
	logger        *slog.Logger
	lastMu        sync.Mutex
	lastAnomalyAt time.Time
}

func NewServer(cfg Config, logger *slog.Logger) *Server {
	reg := prometheus.NewRegistry()
	reg.MustRegister(prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))
	return &Server{
		analyzer: analytics.NewAnalyzer(cfg.Window, cfg.Threshold),
		cache:    cache.New(cfg.RedisAddr),
		col:      metrics.New(reg),
		reg:      reg,
		events:   make(chan Event, cfg.QueueSize),
		logger:   logger,
	}
}

func (s *Server) submit(ctx context.Context, ev Event) error {
	select {
	case s.events <- ev:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) worker() {
	for ev := range s.events {
		res := s.analyzer.Push(ev.RPS)
		if res.Anomaly {
			s.col.OnAnomaly()
			s.logAnomaly(res)
		}
		s.col.OnEvent(s.analyzer.Filled(), res.Mean)
		if s.cache.Enabled() {
			payload, err := json.Marshal(ev)
			if err == nil {
				_ = s.cache.SaveEvent(context.Background(), payload)
			}
		}
	}
}

func (s *Server) logAnomaly(res analytics.Result) {
	s.lastMu.Lock()
	defer s.lastMu.Unlock()
	if time.Since(s.lastAnomalyAt) < time.Second {
		return
	}
	s.lastAnomalyAt = time.Now()
	s.logger.Warn("anomaly detected",
		"value", res.Value,
		"mean", res.Mean,
		"stddev", res.StdDev,
		"z", res.ZScore)
}

func (s *Server) handleIngest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	var ev Event
	if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	if ev.Timestamp == 0 {
		ev.Timestamp = time.Now().Unix()
	}
	ctx, cancel := context.WithTimeout(r.Context(), 100*time.Millisecond)
	defer cancel()
	if err := s.submit(ctx, ev); err != nil {
		http.Error(w, "queue overflow", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{"status": "queued"})
}

func (s *Server) handleAnalyze(w http.ResponseWriter, r *http.Request) {
	if s.analyzer.Filled() == 0 && s.cache.Enabled() {
		s.rewarm(r.Context())
	}
	snap := s.analyzer.Snapshot()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(snap)
}

func (s *Server) rewarm(ctx context.Context) {
	items, err := s.cache.LoadRecent(ctx, s.analyzer.Window())
	if err != nil {
		return
	}
	for i := len(items) - 1; i >= 0; i-- {
		var ev Event
		if json.Unmarshal(items[i], &ev) == nil {
			s.analyzer.Push(ev.RPS)
		}
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	w.Write([]byte("ok"))
}

func (s *Server) instrument(route string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next(w, r)
		s.col.Observe(route, time.Since(start).Seconds())
	}
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/ingest", s.instrument("/ingest", s.handleIngest))
	mux.HandleFunc("/analyze", s.instrument("/analyze", s.handleAnalyze))
	mux.HandleFunc("/healthz", s.instrument("/healthz", s.handleHealth))
	mux.Handle("/metrics", promhttp.HandlerFor(s.reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	cfg := LoadConfig()
	srv := NewServer(cfg, logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if !srv.cache.Enabled() {
		logger.Info("cache disabled, REDIS_ADDR is empty")
	} else if err := srv.cache.Ping(ctx); err != nil {
		logger.Warn("redis unreachable, cache disabled", "addr", cfg.RedisAddr, "err", err)
		srv.cache = cache.New("")
	} else {
		logger.Info("redis connected", "addr", cfg.RedisAddr)
	}

	var wg sync.WaitGroup
	for i := 0; i < cfg.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			srv.worker()
		}()
	}

	httpSrv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           srv.routes(),
		ReadHeaderTimeout: 2 * time.Second,
	}

	go func() {
		<-ctx.Done()
		logger.Info("shutting down")
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shCtx)
	}()

	logger.Info("analytics service started",
		"addr", cfg.Addr,
		"window", cfg.Window,
		"threshold", cfg.Threshold,
		"workers", cfg.Workers,
		"queue", cfg.QueueSize,
		"cache", srv.cache.Enabled())
	if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("server failed", "err", err)
		os.Exit(1)
	}
	close(srv.events)
	wg.Wait()
	logger.Info("stopped")
}
