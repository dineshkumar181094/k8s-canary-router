package admission

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/dineshkumar181094/k8s-canary-router/internal/provider"
)

func router(t *testing.T, percent int) *Handler {
	t.Helper()
	fixed, err := provider.Fixed(percent)
	if err != nil {
		t.Fatal(err)
	}
	h, err := New(fixed, "example.org/canary")
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func requestBody(op, ns, sub, labels string, dry bool) string {
	return fmt.Sprintf(`{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview",
"request":{"uid":"review-42","operation":%q,"namespace":%q,"subResource":%q,
"dryRun":%t,"object":{"metadata":{"name":"job","labels":%s},"spec":{"count":9007199254740993}}}}`, op, ns, sub, dry, labels)
}

func post(t *testing.T, h *Handler, body string) *response {
	t.Helper()
	r := httptest.NewRequest("POST", "/mutate", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json; charset=utf-8")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var got review
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.Response == nil ||
		got.Request != nil || got.Kind != "AdmissionReview" || got.APIVersion != version ||
		got.Response.UID != "review-42" || !got.Response.Allowed {
		t.Errorf("bad response: %d %s", w.Code, w.Body)
		return &response{}
	}
	return got.Response
}

func TestLabelPatch(t *testing.T) {
	h := router(t, 100)
	for _, tc := range []struct{ labels, patch string }{
		{"null", `[{"op":"add","path":"/metadata/labels","value":{"example.org/canary":"true"}}]`},
		{"{}", `[{"op":"add","path":"/metadata/labels/example.org~1canary","value":"true"}]`},
		{`{"other":"keep"}`, `[{"op":"add","path":"/metadata/labels/example.org~1canary","value":"true"}]`},
	} {
		got := post(t, h, requestBody("CREATE", "demo", "", tc.labels, false))
		if got.PatchType != "JSONPatch" || string(got.Patch) != tc.patch {
			t.Errorf("unexpected patch: %s", got.Patch)
		}
	}
}

func TestSkipsAndDryRun(t *testing.T) {
	h := router(t, 50)
	for _, body := range []string{
		requestBody("UPDATE", "demo", "", "{}", false),
		requestBody("CREATE", "demo", "binding", "{}", false),
		requestBody("CREATE", "", "", "{}", false),
		requestBody("CREATE", "demo", "", `{"example.org/canary":"false"}`, false),
	} {
		if got := post(t, h, body); got.Patch != nil || got.PatchType != "" {
			t.Fatal("unexpected mutation")
		}
	}
	for i, dry := range []bool{true, false, true, true, false} {
		got := post(t, h, requestBody("CREATE", "demo", "", "{}", dry))
		if strings.Contains(string(got.Patch), `"true"`) != (i >= 2) {
			t.Fatalf("step %d: %s", i, got.Patch)
		}
	}
	w := httptest.NewRecorder()
	h.Metrics(w, nil)
	for _, line := range []string{`{target="stable"} 1`, `{target="canary"} 1`, "weight_percent 50", "provider_up 1"} {
		if !strings.Contains(w.Body.String(), line) {
			t.Errorf("missing %s", line)
		}
	}
}

func TestConcurrentDistribution(t *testing.T) {
	for _, weight := range []int{0, 1, 17, 50, 99, 100} {
		h := router(t, weight)
		var group sync.WaitGroup
		for range 100 {
			group.Go(func() { post(t, h, requestBody("CREATE", "demo", "", "{}", false)) })
		}
		group.Wait()
		if h.canary.Load() != uint64(weight) || h.stable.Load() != uint64(100-weight) {
			t.Fatalf("wrong split for %d", weight)
		}
	}
}

func TestMalformedInput(t *testing.T) {
	h := router(t, 50)
	for _, tc := range []struct {
		method, media, body string
		code                int
	}{
		{"GET", "application/json", "{}", 405},
		{"POST", "text/plain", "{}", 415},
		{"POST", "application/json", "{}", 400},
		{"POST", "application/json", `{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview","request":{"uid":"a","namespace":"a","operation":"CREATE"}}`, 400},
		{"POST", "application/json", strings.Repeat("x", 4<<20+1), 400},
	} {
		r := httptest.NewRequest(tc.method, "/mutate", strings.NewReader(tc.body))
		r.Header.Set("Content-Type", tc.media)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.code {
			t.Errorf("got %d, want %d", w.Code, tc.code)
		}
	}
	for _, key := range []string{"", "bad/key/extra", "/bad", "bad prefix/key", "Bad/key", strings.Repeat("a", 64)} {
		if _, err := New(h.source, key); err == nil {
			t.Errorf("accepted invalid key %q", key)
		}
	}
}

var _ http.Handler = (*Handler)(nil)
