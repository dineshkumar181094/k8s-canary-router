// Command bridge connects Argo's revision lifecycle to Spark's controller
// partitions and admission endpoints in the isolated demonstration cluster.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/dineshkumar181094/k8s-canary-router/internal/provider"
)

const (
	account    = "/var/run/secrets/kubernetes.io/serviceaccount/"
	rolloutURL = "/apis/argoproj.io/v1alpha1/namespaces/operators/rollouts/spark"
)

type api struct{ client *http.Client }

func verifiedClient(caPath, name string, timeout time.Duration) *http.Client {
	pem, err := os.ReadFile(caPath)
	if err != nil {
		log.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		log.Fatal("Invalid CA bundle")
	}
	return &http.Client{Timeout: timeout, Transport: &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs: pool, ServerName: name, MinVersion: tls.VersionTLS12,
	}}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func (k api) get(ctx context.Context, path string, object any) error {
	token, err := os.ReadFile(account + "token")
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://kubernetes.default.svc"+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	resp, err := k.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %s", path, resp.Status)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(object)
}

type plan struct {
	Primary, Secondary string
	Weight             int
}

// Only a current, observed Rollout may change which revisions compete for
// each lease. On abort, the stable revision takes back the secondary lease.
func routingPlan(data []byte) (plan, error) {
	w, err := provider.RolloutWeight(data)
	if err != nil {
		return plan{}, err
	}
	var obj struct {
		Status struct {
			StableRS, CurrentPodHash, Phase string
			Abort                           bool
		}
	}
	if err = json.Unmarshal(data, &obj); err != nil {
		return plan{}, err
	}
	s := obj.Status
	if s.StableRS == "" {
		return plan{}, errors.New("waiting for first stable revision")
	}
	p := plan{Primary: s.StableRS, Secondary: s.StableRS}
	if !s.Abort && s.CurrentPodHash != "" && (s.Phase == "Progressing" || s.Phase == "Paused") {
		p.Secondary = s.CurrentPodHash
		p.Weight = w
	}
	return p, nil
}

func (k api) observe(ctx context.Context) (plan, error) {
	var raw json.RawMessage
	if err := k.get(ctx, rolloutURL, &raw); err != nil {
		return plan{}, err
	}
	return routingPlan(raw)
}

// Each slot has a permanent lease name across releases. Starting a process
// only makes it an election contender. It must acquire the lock before work.
func worker(ctx context.Context, k api, slot string) error {
	hash := os.Getenv("POD_HASH")
	if hash == "" {
		return errors.New("missing pod revision")
	}
	args := []string{"controller", "start", "--namespaces=jobs", "--leader-election=true",
		"--leader-election-lock-namespace=operators", "--leader-election-lock-name=spark-" + slot,
		"--leader-election-lease-duration=10s", "--leader-election-renew-deadline=7s",
		"--leader-election-retry-period=2s", "--health-probe-bind-address=0", "--metrics-bind-address=0"}
	if slot == "primary" {
		args = append(args, "--application-selector=canary-candidate!=true")
	} else {
		args = append(args, "--application-selector=canary-candidate=true", "--applications-only=true")
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var child *exec.Cmd
	var done chan error
	stop := func() {
		if child == nil {
			return
		}
		log.Printf("leaving election slot=%s revision=%s", slot, hash)
		_ = child.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			_ = child.Process.Kill()
			<-done
		}
		child = nil
		done = nil
	}
	defer stop()
	var previousError string
	for {
		p, err := k.observe(ctx)
		if err != nil {
			if err.Error() != previousError {
				log.Printf("holding current role: %v", err)
				previousError = err.Error()
			}
		} else {
			previousError = ""
			desired := p.Primary
			if slot == "secondary" {
				desired = p.Secondary
			}
			if desired != hash {
				stop()
			} else if child == nil && ctx.Err() == nil {
				log.Printf("entering election slot=%s revision=%s", slot, hash)
				child = exec.Command("/usr/bin/spark-operator", args...)
				child.Stdout = os.Stdout
				child.Stderr = os.Stderr
				if err := child.Start(); err != nil {
					child = nil
					return err
				}
				done = make(chan error, 1)
				go func(c *exec.Cmd, ch chan error) { ch <- c.Wait() }(child, done)
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case err := <-done:
			child = nil
			return fmt.Errorf("controller exited unexpectedly: %v", err)
		case <-ticker.C:
		}
	}
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("expected primary, secondary or gateway")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer cancel()
	k := api{verifiedClient(account+"ca.crt", "", 2*time.Second)}
	var err error
	switch os.Args[1] {
	case "primary", "secondary":
		err = worker(ctx, k, os.Args[1])
	case "gateway":
		err = serveGateway(ctx, k)
	default:
		log.Fatal("unknown mode")
	}
	if err != nil {
		log.Fatal(err)
	}
}
