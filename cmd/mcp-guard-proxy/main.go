package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	mcpguard "github.com/zhichenghe/mcp-guard-go"
)

func main() {
	var (
		listenAddr      = flag.String("listen", ":8080", "Address to listen on")
		upstreamRaw     = flag.String("upstream", "", "Upstream MCP HTTP server URL (e.g. http://127.0.0.1:3000)")
		configPath      = flag.String("config", "", "Path to JSON guardrail config file")
		metricsPath     = flag.String("metrics-path", "/metrics", "Prometheus metrics HTTP path")
		healthPath      = flag.String("health-path", "/healthz", "Health check HTTP path")
		logFormat       = flag.String("log-format", "json", "Log format: json or text")
		shutdownTimeout = flag.Duration("shutdown-timeout", 15*time.Second, "Graceful shutdown timeout")
	)
	flag.Parse()

	logger := newLogger(*logFormat)
	if *upstreamRaw == "" {
		logger.Error("missing required --upstream flag")
		os.Exit(2)
	}

	upstreamURL, err := url.Parse(*upstreamRaw)
	if err != nil || upstreamURL.Scheme == "" || upstreamURL.Host == "" {
		logger.Error("invalid --upstream URL", slog.String("upstream", *upstreamRaw))
		os.Exit(2)
	}

	cfg := &ProxyConfig{
		OutputGuard: &OutputGuardJSONConfig{
			RedactSecrets: true,
		},
	}
	if *configPath != "" {
		cfg, err = LoadConfig(*configPath)
		if err != nil {
			logger.Error("failed to load config", slog.String("error", err.Error()))
			os.Exit(1)
		}
	}

	guard, err := cfg.BuildGuard(logger)
	if err != nil {
		logger.Error("failed to initialize guard", slog.String("error", err.Error()))
		os.Exit(1)
	}

	mwCfg := mcpguard.HTTPMiddlewareConfig{
		MaxBodyBytes:      cfg.MaxBodyBytes,
		IgnoreToolIsError: cfg.IgnoreToolIsError,
	}
	handler := newProxyHandler(upstreamURL, http.DefaultTransport, guard, mwCfg, *metricsPath, *healthPath)

	srv := &http.Server{
		Addr:              *listenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		logger.Info("mcp-guard-proxy listening",
			slog.String("listen", *listenAddr),
			slog.String("upstream", upstreamURL.String()),
			slog.String("metrics", *metricsPath),
			slog.String("health", *healthPath),
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server error", slog.String("error", err.Error()))
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down mcp-guard-proxy")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), *shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func newProxyHandler(
	upstreamURL *url.URL,
	transport http.RoundTripper,
	guard *mcpguard.Guard,
	mwCfg mcpguard.HTTPMiddlewareConfig,
	metricsPath, healthPath string,
) http.Handler {
	proxy := httputil.NewSingleHostReverseProxy(upstreamURL)
	// Flush immediately so MCP Streamable HTTP SSE events stream without buffering.
	proxy.FlushInterval = -1
	if transport != nil {
		proxy.Transport = transport
	}
	origDirector := proxy.Director
	proxy.Director = func(req *http.Request) {
		origDirector(req)
		req.Host = upstreamURL.Host
	}

	guardedProxy := guard.HTTPMiddleware(proxy, mwCfg)

	mux := http.NewServeMux()
	if metricsPath != "" {
		mux.Handle(metricsPath, guard.PrometheusHandler())
	}
	if healthPath != "" {
		mux.HandleFunc(healthPath, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintln(w, `{"status":"ok"}`)
		})
	}
	mux.Handle("/", guardedProxy)
	return mux
}

func newLogger(format string) *slog.Logger {
	opts := &slog.HandlerOptions{Level: slog.LevelInfo}
	if format == "text" {
		return slog.New(slog.NewTextHandler(os.Stdout, opts))
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, opts))
}
