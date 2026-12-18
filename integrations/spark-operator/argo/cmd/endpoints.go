package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

type endpoint struct{ Pod, Address, Revision, Image string }
type routes struct {
	Stable, Candidate endpoint
	Weight            int
	Updated           time.Time
}
type routingTable struct{ live atomic.Pointer[routes] }

func (k api) leader(ctx context.Context, slot string) (endpoint, error) {
	var lease struct {
		Spec struct {
			HolderIdentity       string
			RenewTime            time.Time
			LeaseDurationSeconds int
		}
	}
	if err := k.get(ctx, "/apis/coordination.k8s.io/v1/namespaces/operators/leases/spark-"+slot, &lease); err != nil {
		return endpoint{}, err
	}
	name, _, found := strings.Cut(lease.Spec.HolderIdentity, "_")
	if !found || !strings.HasPrefix(name, "spark-") || strings.ContainsAny(name, "/?.") ||
		time.Since(lease.Spec.RenewTime) >= time.Duration(lease.Spec.LeaseDurationSeconds)*time.Second {
		return endpoint{}, errors.New("no current " + slot + " lease holder")
	}
	var pod operatorPod
	if err := k.get(ctx, "/api/v1/namespaces/operators/pods/"+name, &pod); err != nil {
		return endpoint{}, err
	}
	return pod.endpoint()
}

type operatorPod struct {
	Metadata struct {
		Name              string
		Labels            map[string]string
		DeletionTimestamp *time.Time
	}
	Spec struct {
		Containers []struct{ Name, Image string }
	}
	Status struct {
		PodIP      string
		Conditions []struct{ Type, Status string }
	}
}

func (pod operatorPod) endpoint() (endpoint, error) {
	name := pod.Metadata.Name
	ready := false
	for _, condition := range pod.Status.Conditions {
		if condition.Type == "Ready" && condition.Status == "True" {
			ready = true
		}
	}
	if !ready || pod.Metadata.DeletionTimestamp != nil || net.ParseIP(pod.Status.PodIP) == nil {
		return endpoint{}, fmt.Errorf("waiting for ready pod %s", name)
	}
	for _, c := range pod.Spec.Containers {
		if c.Name == "webhook" {
			return endpoint{name, net.JoinHostPort(pod.Status.PodIP, "9443"), pod.Metadata.Labels["rollouts-pod-template-hash"], c.Image}, nil
		}
	}
	return endpoint{}, errors.New("missing webhook container")
}

// Webhook serving is stateless. After promotion a ready replica of the
// new stable revision can accept admission while the previous controller
// lease expires. Reconciliation still requires acquiring that lease.
func (k api) stableWebhook(ctx context.Context, hash string) (endpoint, error) {
	if leader, err := k.leader(ctx, "primary"); err == nil && leader.Revision == hash {
		return leader, nil
	}
	var pods struct{ Items []operatorPod }
	selector := url.QueryEscape("app=spark-operator,rollouts-pod-template-hash=" + hash)
	if err := k.get(ctx, "/api/v1/namespaces/operators/pods?labelSelector="+selector, &pods); err != nil {
		return endpoint{}, err
	}
	for _, pod := range pods.Items {
		if target, err := pod.endpoint(); err == nil && target.Revision == hash {
			return target, nil
		}
	}
	return endpoint{}, errors.New("no ready webhook on stable revision")
}

func (t *routingTable) refresh(ctx context.Context, k api) error {
	p, err := k.observe(ctx)
	if err != nil {
		return err
	}
	stable, err := k.stableWebhook(ctx, p.Primary)
	if err != nil {
		return err
	}
	next := &routes{Stable: stable, Weight: 0, Updated: time.Now()}
	// The original stable webhook remains available during rollback. New
	// canary assignments require a verified leader on the requested revision.
	if p.Primary == p.Secondary {
		next.Candidate = stable
	} else if candidate, err := k.leader(ctx, "secondary"); err == nil && candidate.Revision == p.Secondary {
		next.Candidate = candidate
		next.Weight = p.Weight
	}
	old := t.live.Swap(next)
	if old == nil || old.Stable != next.Stable || old.Candidate != next.Candidate || old.Weight != next.Weight {
		log.Printf("routing stable=%s canary=%s weight=%d", stable.Pod, next.Candidate.Pod, next.Weight)
	}
	return nil
}

func (t *routingTable) run(ctx context.Context, k api) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var last string
	for {
		if err := t.refresh(ctx, k); err != nil {
			// No additional canary assignments with an unconfirmed Rollout.
			t.live.Store(nil)
			if last != err.Error() {
				log.Printf("routing unavailable: %v", err)
				last = err.Error()
			}
		} else {
			last = ""
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
