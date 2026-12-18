package provider

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const serviceAccount = "/var/run/secrets/kubernetes.io/serviceaccount/"

type Argo struct {
	endpoint  string
	tokenPath string
	client    *http.Client
	interval  time.Duration
	last      atomic.Pointer[sample]
}

var dnsPart = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)

func NewArgo(namespace, name string, interval time.Duration) (*Argo, error) {
	if !dnsPart.MatchString(namespace) || len(namespace) > 63 || len(name) > 253 {
		return nil, errors.New("invalid Rollout namespace or name")
	}
	for _, part := range strings.Split(name, ".") {
		if !dnsPart.MatchString(part) || len(part) > 63 {
			return nil, errors.New("invalid Rollout name")
		}
	}
	if interval < time.Second || interval > time.Minute {
		return nil, errors.New("poll interval must be between 1s and 1m")
	}
	pem, err := os.ReadFile(serviceAccount + "ca.crt")
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("invalid Kubernetes API CA")
	}
	return &Argo{
		endpoint:  "https://kubernetes.default.svc/apis/argoproj.io/v1alpha1/namespaces/" + namespace + "/rollouts/" + name,
		tokenPath: serviceAccount + "token",
		client: &http.Client{
			Timeout:       min(interval, 4*time.Second),
			Transport:     &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		interval: interval,
	}, nil
}

func (a *Argo) Current() Snapshot {
	s := a.last.Load()
	if s == nil || time.Since(s.at) >= 3*a.interval {
		return Snapshot{}
	}
	return s.Snapshot
}

func (a *Argo) Run(ctx context.Context) {
	ticker := time.NewTicker(a.interval)
	defer ticker.Stop()
	for {
		a.refresh(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (a *Argo) refresh(ctx context.Context) {
	weight, err := a.fetch(ctx)
	next := &sample{at: time.Now(), Snapshot: Snapshot{Weight: weight, Available: err == nil}}
	prev := a.last.Swap(next)
	if prev != nil && prev.Snapshot == next.Snapshot {
		return
	}
	if err != nil {
		slog.Warn("Rollout unavailable, routing to stable", "error", err)
	} else {
		slog.Info("Rollout weight refreshed", "percent", weight)
	}
}

func (a *Argo) fetch(ctx context.Context) (int, error) {
	// Projected service account tokens rotate while the container runs.
	token, err := os.ReadFile(a.tokenPath)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.endpoint, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	res, err := a.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("Kubernetes API returned HTTP %d", res.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if err != nil {
		return 0, err
	}
	return RolloutWeight(data)
}

// RolloutWeight reads the fields used by the stepped-canary adapter. A pause or analysis
// step inherits the preceding setWeight. The terminal index retires the split.
func RolloutWeight(data []byte) (int, error) {
	var r struct {
		Metadata struct{ Generation int64 }
		Spec     struct {
			Strategy struct {
				Canary *struct {
					Steps []struct{ SetWeight *int }
				}
			}
		}
		Status struct {
			Phase, StableRS, CurrentPodHash string
			ObservedGeneration              json.Number
			Abort                           bool
			CurrentStepIndex                *int
		}
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return 0, errors.New("invalid Rollout response")
	}
	s := r.Status
	if r.Spec.Strategy.Canary == nil {
		return 0, errors.New("expected a canary strategy")
	}
	if r.Metadata.Generation <= 0 || string(s.ObservedGeneration) != strconv.FormatInt(r.Metadata.Generation, 10) {
		return 0, errors.New("Rollout status has not observed the current generation")
	}
	if s.Abort || (s.Phase != "Progressing" && s.Phase != "Paused") ||
		s.StableRS == "" || s.CurrentPodHash == "" || s.CurrentPodHash == s.StableRS {
		return 0, nil
	}
	steps := r.Spec.Strategy.Canary.Steps
	if s.CurrentStepIndex == nil || *s.CurrentStepIndex < 0 || *s.CurrentStepIndex >= len(steps) {
		return 0, nil
	}
	for i := *s.CurrentStepIndex; i >= 0; i-- {
		if w := steps[i].SetWeight; w != nil {
			if *w < 0 || *w > 100 {
				return 0, errors.New("invalid Rollout weight")
			}
			return *w, nil
		}
	}
	return 0, nil
}
