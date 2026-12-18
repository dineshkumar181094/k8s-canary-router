package provider

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const paused = `{"metadata":{"generation":3},"spec":{"strategy":{"canary":{"steps":[
    {"pause":{}},{"setWeight":15},{"analysis":{}},{"setWeight":55},{"pause":{}}
]}}},"status":{"observedGeneration":"3","phase":"Paused","currentStepIndex":4,
"stableRS":"old","currentPodHash":"new","abort":false}}`

func TestRolloutWeight(t *testing.T) {
	for _, tc := range []struct {
		name, old, replacement string
		want                   int
		invalid                bool
	}{
		{"pause", "Paused", "Paused", 55, false},
		{"progress", "Paused", "Progressing", 55, false},
		{"analysis", "Index\":4", "Index\":2", 15, false},
		{"set weight", "Index\":4", "Index\":1", 15, false},
		{"first pause", "Index\":4", "Index\":0", 0, false},
		{"terminal index", "Index\":4", "Index\":5", 0, false},
		{"nil index", "Index\":4", "Index\":null", 0, false},
		{"negative index", "Index\":4", "Index\":-1", 0, false},
		{"abort", "false", "true", 0, false},
		{"healthy", "Paused", "Healthy", 0, false},
		{"degraded", "Paused", "Degraded", 0, false},
		{"unknown", "Paused", "Other", 0, false},
		{"promoted", "new", "old", 0, false},
		{"first deploy", "old", "", 0, false},
		{"zero", "55", "0", 0, false},
		{"too large", "55", "101", 0, true},
		{"outdated", "\"3\"", "\"2\"", 0, true},
		{"numeric generation", "\"3\"", "3", 55, false},
		{"blue green", "canary", "blueGreen", 0, true},
		{"malformed", "{", "?", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := RolloutWeight([]byte(strings.Replace(paused, tc.old, tc.replacement, 1)))
			if got != tc.want || (err != nil) != tc.invalid {
				t.Fatalf("got %d, %v", got, err)
			}
		})
	}
}

func TestRefreshFallbackAndTokenRotation(t *testing.T) {
	token := filepath.Join(t.TempDir(), "token")
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rollouts/demo" || r.Method != "GET" {
			t.Error("unexpected request")
		}
		switch r.Header.Get("Authorization") {
		case "Bearer first":
			fmt.Fprint(w, paused)
		case "Bearer next":
			fmt.Fprint(w, strings.Replace(paused, "55", "25", 1))
		case "Bearer missing":
			w.WriteHeader(404)
		default:
			w.WriteHeader(403)
		}
	}))
	defer srv.Close()
	a := &Argo{endpoint: srv.URL + "/rollouts/demo", tokenPath: token, client: srv.Client(), interval: time.Second}
	if a.Current() != (Snapshot{}) {
		t.Fatal("unsafe initial state")
	}
	for _, tc := range []struct {
		token string
		want  Snapshot
	}{
		{"first", Snapshot{55, true}}, {"next", Snapshot{25, true}}, {"denied", Snapshot{}},
		{"first", Snapshot{55, true}}, {"missing", Snapshot{}},
	} {
		if err := os.WriteFile(token, []byte(tc.token+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		a.refresh(context.Background())
		if a.Current() != tc.want {
			t.Fatalf("got %+v, want %+v", a.Current(), tc.want)
		}
	}
	a.last.Store(&sample{Snapshot: Snapshot{55, true}, at: time.Now().Add(-4 * time.Second)})
	if a.Current() != (Snapshot{}) {
		t.Fatal("stale weight used")
	}
}

func TestInvalidSettings(t *testing.T) {
	for _, weight := range []int{-1, 101} {
		if _, err := Fixed(weight); err == nil {
			t.Fatal("accepted invalid weight")
		}
	}
	for _, name := range []string{"", "../other", "a/b", "rollout?x", "Bad"} {
		if _, err := NewArgo("default", name, time.Second); err == nil {
			t.Fatal("accepted invalid name")
		}
	}
}
