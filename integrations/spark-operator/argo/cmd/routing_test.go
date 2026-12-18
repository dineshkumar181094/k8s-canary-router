package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestReadyWebhook(t *testing.T) {
	var pod operatorPod
	err := json.Unmarshal([]byte(`{"metadata":{"name":"new-pod","labels":{"rollouts-pod-template-hash":"new"}},"spec":{"containers":[{"name":"primary","image":"controller"},{"name":"webhook","image":"new-image"}]},"status":{"podIP":"2001:db8::1","conditions":[{"type":"Ready","status":"True"}]}}`), &pod)
	if err != nil {
		t.Fatal(err)
	}
	target, err := pod.endpoint()
	if err != nil || target != (endpoint{"new-pod", "[2001:db8::1]:9443", "new", "new-image"}) {
		t.Fatalf("unexpected webhook: %+v, %v", target, err)
	}
	now := time.Now()
	pod.Metadata.DeletionTimestamp = &now
	if _, err := pod.endpoint(); err == nil {
		t.Error("used a terminating replica")
	}
	pod.Metadata.DeletionTimestamp = nil
	pod.Status.Conditions[0].Status = "False"
	if _, err := pod.endpoint(); err == nil {
		t.Error("used an unready replica")
	}
	pod.Status.Conditions[0].Status = "True"
	pod.Spec.Containers = pod.Spec.Containers[:1]
	if _, err := pod.endpoint(); err == nil {
		t.Error("used a pod without a webhook")
	}
}

func TestGatewayHandoff(t *testing.T) {
	backend := func(name string) *httptest.Server {
		s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var in review
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Request == nil {
				t.Error("invalid forwarded review")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			fmt.Fprintf(w, `{"response":{"uid":%q,"allowed":true,"warnings":[%q]}}`, in.Request.UID, name+"/"+in.Request.Object.Metadata.Labels[label])
		}))
		t.Cleanup(s.Close)
		return s
	}
	stable, candidate := backend("stable"), backend("candidate")
	g := &gateway{client: stable.Client()}
	state := routes{
		Stable:    endpoint{Address: stable.Listener.Addr().String()},
		Candidate: endpoint{Address: candidate.Listener.Addr().String()},
		Weight:    50, Updated: time.Now(),
	}
	g.live.Store(&state)
	send := func(operation string, dry bool, labels string, expected string, code int) {
		t.Helper()
		body := fmt.Sprintf(`{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview","request":{"uid":"123","namespace":"jobs","operation":%q,"resource":{"group":"sparkoperator.k8s.io","version":"v1beta2","resource":"sparkapplications"},"dryRun":%t,"object":{"metadata":{"labels":%s}}}}`, operation, dry, labels)
		w := httptest.NewRecorder()
		g.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/mutate", strings.NewReader(body)))
		if w.Code != code || !strings.Contains(w.Body.String(), expected) {
			t.Fatalf("wanted %d %q, got %d %s", code, expected, w.Code, w.Body.String())
		}
	}
	send("CREATE", true, "null", "stable/false", 200)
	send("CREATE", false, "null", "stable/false", 200)
	send("CREATE", false, "{}", "candidate/true", 200)
	const carried = `{"canary-candidate":"true"}`
	send("UPDATE", false, carried, "candidate/true", 200)
	// An unconfirmed candidate cannot accept a labeled update during rollout.
	waiting := routes{Stable: state.Stable, Updated: time.Now()}
	g.live.Store(&waiting)
	send("UPDATE", false, carried, "waiting for candidate", 503)
	// After an abort, the label stays true while stable serves both partitions.
	g.live.Store(&routes{Stable: state.Stable, Candidate: state.Stable, Updated: time.Now()})
	send("UPDATE", false, carried, "stable/true", 200)
	send("CREATE", false, "{}", "stable/false", 200)
}
