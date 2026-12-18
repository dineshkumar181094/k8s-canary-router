// Command router runs a Kubernetes mutating admission webhook.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dineshkumar181094/k8s-canary-router/internal/admission"
	"github.com/dineshkumar181094/k8s-canary-router/internal/provider"
)

func main() {
	if err := run(); err != nil {
		slog.Error("router stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	mode := flag.String("provider", "fixed", "weight provider: fixed or argo")
	weight := flag.Int("weight", 0, "fixed canary percentage (0-100)")
	name := flag.String("rollout-name", "", "Argo Rollout name")
	namespace := flag.String("rollout-namespace", "", "Argo Rollout namespace")
	interval := flag.Duration("poll-interval", 5*time.Second, "Argo refresh interval (1s-1m)")
	key := flag.String("label-key", "canary-candidate", "label assigned on CREATE")
	cert := flag.String("tls-cert", "/tls/tls.crt", "serving certificate")
	privateKey := flag.String("tls-key", "/tls/tls.key", "serving private key")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var src provider.Source
	switch *mode {
	case "fixed":
		fixed, err := provider.Fixed(*weight)
		if err != nil {
			return err
		}
		src = fixed
	case "argo":
		argo, err := provider.NewArgo(*namespace, *name, *interval)
		if err != nil {
			return err
		}
		src = argo
		go argo.Run(ctx)
	default:
		return fmt.Errorf("unsupported provider %q", *mode)
	}
	handler, err := admission.New(src, *key)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("/mutate", handler)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	metrics := http.NewServeMux()
	metrics.HandleFunc("GET /metrics", handler.Metrics)
	webhook := server(":8443", mux)
	monitoring := server(":8080", metrics)
	failures := make(chan error, 2)
	go func() { failures <- webhook.ListenAndServeTLS(*cert, *privateKey) }()
	go func() { failures <- monitoring.ListenAndServe() }()
	slog.Info("starting canary router", "provider", *mode, "label", *key)
	select {
	case err = <-failures:
	case <-ctx.Done():
	}
	timeout, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	return errors.Join(err, webhook.Shutdown(timeout), monitoring.Shutdown(timeout))
}

func server(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr: addr, Handler: handler,
		TLSConfig:         &tls.Config{MinVersion: tls.VersionTLS12},
		ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 32768,
	}
}
