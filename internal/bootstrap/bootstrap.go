package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"hackathon-backend/app/alert"
	"hackathon-backend/app/backtest"
	"hackathon-backend/app/chart"
	"hackathon-backend/app/condition"
	"hackathon-backend/app/daily"
	"hackathon-backend/app/engine"
	"hackathon-backend/app/marketdata"
	"hackathon-backend/app/news"
	"hackathon-backend/app/rule"
	"hackathon-backend/internal/httpx"
	"hackathon-backend/internal/store"
)

// Config holds runtime settings for the alert engine process.
type Config struct {
	Addr          string
	DBPath        string
	UIDir         string // built UI (app/ui/dist) served at /; skipped if not built
	TwelveDataKey string
	Logger        *slog.Logger
}

// Run boots the store, caches, marketdata, engine, workers, and HTTP server,
// blocking until ctx is cancelled or the HTTP server fails.
func Run(ctx context.Context, cfg Config) error {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	if cfg.Addr == "" {
		cfg.Addr = ":8080"
	}
	if cfg.DBPath == "" {
		cfg.DBPath = "engine.db"
	}

	st, err := store.Open(ctx, cfg.DBPath, store.WriterOptions{})
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer func() {
		if err := st.Close(); err != nil {
			log.Error("close store", "err", err)
		}
	}()

	md := marketdata.NewService(marketdata.Config{
		APIKey: cfg.TwelveDataKey,
		Cache:  cacheStore{w: st.Writer},
		Lookup: condition.Lookup,
		Logger: log,
	})
	if err := st.ScanCache(ctx, func(r store.CacheRow) error {
		if err := md.LoadCache(marketdata.CacheEntry{
			Endpoint:  r.Endpoint,
			Symbol:    r.Symbol,
			Params:    r.Params,
			FetchedAt: r.FetchedAt,
			Body:      r.Body,
		}); err != nil {
			log.Warn("skipping broken api_cache row", "endpoint", r.Endpoint, "symbol", r.Symbol, "err", err)
		}
		return nil
	}); err != nil {
		return fmt.Errorf("scan api_cache: %w", err)
	}

	ws := marketdata.NewStream(marketdata.StreamConfig{
		APIKey: cfg.TwelveDataKey,
		Logger: log,
	})

	ruleRepo := rule.NewRepository(st)
	allRules, err := ruleRepo.All(ctx)
	if err != nil {
		return fmt.Errorf("load rules: %w", err)
	}

	eng := engine.New(engine.Deps{
		Writer: st.Writer,
		State:  st,
		Rules:  ruleRepo,
		Client: md,
		Stream: ws,
		Log:    log,
	})
	nw := news.New(md, st, st.Writer, nil)
	if err := nw.Load(ctx, allRules); err != nil {
		return fmt.Errorf("load news worker: %w", err)
	}
	dw := daily.New(daily.Config{
		Markets: backtest.Markets(),
		Rules:   dailyRules{repo: ruleRepo, st: st},
		Data:    md,
		Sink:    dailySink{w: st.Writer},
		Log:     log,
	})

	ruleSvc := rule.NewService(ruleRepo, ruleRouter{eng: eng, news: nw, daily: dw}, validator{})
	alertSvc := alert.NewService(alert.NewRepository(st))
	btSvc := backtest.NewService(backtestRules{repo: ruleRepo}, md, nil, log)

	openapiDoc, err := httpx.OpenAPI(condition.JSONSchema())
	if err != nil {
		return fmt.Errorf("build openapi: %w", err)
	}

	router := httpx.NewRouter(log)
	router.GET("/openapi.json", httpx.OpenAPIHandler(openapiDoc))
	rule.NewController(ruleSvc, log).Register(router)
	alert.NewController(alertSvc, log).Register(router)
	backtest.RegisterRoutes(router, btSvc)
	engine.NewController(eng, log).Register(router)
	chart.NewController(chart.NewService(md, st, nil), log).Register(router)
	if httpx.ServeUI(router, cfg.UIDir) {
		log.Info("serving UI", "dir", cfg.UIDir)
	} else if cfg.UIDir != "" {
		log.Warn("UI not served: no index.html; run `npm ci && npm run build` in app/ui", "dir", cfg.UIDir)
	}

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           router,
		ReadHeaderTimeout: 10 * time.Second,
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	wg.Go(func() { md.Run(runCtx) })
	wg.Go(func() { ws.Run(runCtx) })
	wg.Go(func() {
		if err := eng.Run(runCtx); err != nil && runCtx.Err() == nil {
			log.Error("engine stopped", "err", err)
			cancel()
		}
	})
	wg.Go(func() { _ = dw.Run(runCtx) })
	wg.Go(func() { _ = nw.Run(runCtx) })

	errCh := make(chan error, 1)
	go func() {
		log.Info("listening", "addr", cfg.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	var serveErr error
	select {
	case <-runCtx.Done():
	case serveErr = <-errCh:
		cancel()
	}

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutCancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		log.Warn("http shutdown", "err", err)
	}
	wg.Wait()
	return serveErr
}
