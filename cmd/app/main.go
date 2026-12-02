package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"workflowmvp/business/app"
	"workflowmvp/business/demo"
	"workflowmvp/workflow"
	"workflowmvp/workflow/scheduler"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		log.Fatal("DATABASE_URL required")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	sched := scheduler.NewPostgres(pool)
	wf := workflow.NewService(sched)

	runCfg := scheduler.RunConfig{
		Owner: hostname(), PollInterval: time.Second, ClaimBatch: 10,
		LeaseDuration: 30 * time.Second, ReportRetry: 10 * time.Second,
	}

	business := app.New(wf)
	business.Register("demo.process", demo.Builder{})
	business.Register("demo.async", demo.AsyncBuilder{})
	notifier := app.NewNotifier()
	defer notifier.Close()
	watcher := app.NewCompletionWatcher(business, notifier)
	httpAPI := &app.HTTPServer{App: business, Watcher: watcher}
	srv := &http.Server{Addr: getenv("HTTP_ADDR", ":8080"), Handler: httpAPI.Handler()}

	go func() {
		if err := sched.Run(ctx, runCfg); err != nil {
			stop()
		}
	}()
	go watcher.Run(ctx)
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("http server: %v", err)
			stop()
		}
	}()

	<-ctx.Done()
	sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = srv.Shutdown(sctx)
}
func hostname() string { h, _ := os.Hostname(); return h }
func getenv(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
