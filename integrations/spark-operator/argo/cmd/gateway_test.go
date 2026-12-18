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

func TestTransitions(t *testing.T) {
	for _, tc := range []struct {
		phase             string
		abort             bool
		stable, secondary string
		weight            int
	}{
		{"Healthy", false, "old", "old", 0},
		{"Paused", false, "old", "new", 50},
		{"Progressing", false, "old", "new", 50},
		{"Paused", true, "old", "old", 0},
		{"Degraded", false, "old", "old", 0},
		{"Healthy", false, "new", "new", 0},
	} {
		data := fmt.Sprintf(`{"metadata":{"generation":2},"spec":{"strategy":{"canary":{"steps":[{"setWeight":50},{"pause":{}}]}}},"status":{"observedGeneration":"2","stableRS":%q,"currentPodHash":"new","currentStepIndex":1,"phase":%q,"abort":%t}}`, tc.stable, tc.phase, tc.abort)
		p, err := routingPlan([]byte(data))
		if err != nil || p != (plan{tc.stable, tc.secondary, tc.weight}) {
			t.Errorf("got %+v, %v for %+v", p, err, tc)
		}
		if _, err := routingPlan([]byte(strings.Replace(data, `"2"`, `"1"`, 1))); err == nil {
			t.Fatal("accepted stale generation")
		}
	}
}

func TestCompose(t *testing.T) {
	input := []byte(`{"request":{"uid":"xyz","object":{"metadata":{"labels":{"keep":"yes"}},"spec":{"value":9007199254740993}}}}`)
	raw, first, err := inject(input, "true")
	if err != nil || !strings.Contains(string(raw), "9007199254740993") || !strings.Contains(string(raw), `"keep":"yes"`) || !strings.Contains(string(raw), `"canary-candidate":"true"`) {
		t.Fatalf("inject: %s %v", raw, err)
	}
	defaults := []byte(`[{"op":"add","path":"/spec/foo","value":"bar"}]`)
	upstream, _ := json.Marshal(map[string]any{"response": map[string]any{"uid": "xyz", "allowed": true, "patchType": "JSONPatch", "patch": defaults, "warnings": []string{"warning"}}})
	var result struct {
		Response struct {
			Patch    []byte
			Warnings []string
		}
	}
	body, allowed, err := combine(upstream, "xyz", first)
	if err != nil || !allowed || json.Unmarshal(body, &result) != nil || len(result.Response.Warnings) != 1 {
		t.Fatal("lost response details")
	}
	var ops []struct{ Path string }
	if json.Unmarshal(result.Response.Patch, &ops) != nil || len(ops) != 2 || ops[0].Path != "/metadata/labels/canary-candidate" || ops[1].Path != "/spec/foo" {
		t.Fatal(string(result.Response.Patch))
	}
	if _, _, err := combine(upstream, "wrong", first); err == nil {
		t.Fatal("accepted wrong UID")
	}
	denied := []byte(`{"response":{"uid":"xyz","allowed":false,"status":{"message":"invalid"}}}`)
	if data, ok, err := combine(denied, "xyz", first); err != nil || ok || string(data) != string(denied) {
		t.Fatal("changed a denial")
	}
}

func TestNoStaleAdmission(t *testing.T) {
	g := &gateway{}
	for _, state := range []*routes{nil, {Updated: time.Now().Add(-10 * time.Second)}} {
		g.live.Store(state)
		w := httptest.NewRecorder()
		g.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/mutate", nil))
		if w.Code != 503 {
			t.Fatal("served stale admission")
		}
	}
}
