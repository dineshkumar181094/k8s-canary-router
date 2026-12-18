// Package admission handles Kubernetes admission.k8s.io/v1 CREATE requests.
package admission

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/dineshkumar181094/k8s-canary-router/internal/provider"
)

const version = "admission.k8s.io/v1"

type review struct {
	APIVersion string    `json:"apiVersion"`
	Kind       string    `json:"kind"`
	Request    *request  `json:"request,omitempty"`
	Response   *response `json:"response,omitempty"`
}

type request struct {
	UID         string
	Operation   string
	SubResource string
	Namespace   string
	DryRun      bool
	Object      *struct {
		Metadata *struct{ Labels map[string]string }
	}
}

type response struct {
	UID       string `json:"uid"`
	Allowed   bool   `json:"allowed"`
	PatchType string `json:"patchType,omitempty"`
	Patch     []byte `json:"patch,omitempty"`
}

type operation struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value any    `json:"value"`
}

type Handler struct {
	source         provider.Source
	key            string
	path           string
	distribution   Distributor
	stable, canary atomic.Uint64
}

var (
	labelName  = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9_.-]*[A-Za-z0-9])?$`)
	prefixPart = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)
)

func New(source provider.Source, key string) (*Handler, error) {
	name := key
	if prefix, suffix, ok := strings.Cut(key, "/"); ok {
		if len(prefix) > 253 {
			return nil, errors.New("label prefix too long")
		}
		for _, part := range strings.Split(prefix, ".") {
			if len(part) > 63 || !prefixPart.MatchString(part) {
				return nil, errors.New("invalid label prefix")
			}
		}
		name = suffix
	}
	if len(name) > 63 || !labelName.MatchString(name) {
		return nil, errors.New("invalid label name")
	}
	return &Handler{source: source, key: key, path: "/metadata/labels/" + strings.ReplaceAll(key, "/", "~1")}, nil
}

// Distributor spreads assignments across eligible requests, per replica.
type Distributor struct {
	mu        sync.Mutex
	remainder int
}

// Choose spends 100 percentage points per canary selection. Dry runs
// preview the next selection without changing the sequence.
func (d *Distributor) Choose(weight int, preview bool) bool {
	if weight < 0 || weight > 100 {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	total := d.remainder + weight
	if !preview {
		d.remainder = total % 100
	}
	return total >= 100
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		http.Error(w, "JSON required", http.StatusUnsupportedMediaType)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
	if err != nil {
		http.Error(w, "unreadable or oversized request", http.StatusBadRequest)
		return
	}
	var in review
	if json.Unmarshal(body, &in) != nil || in.Kind != "AdmissionReview" || in.APIVersion != version ||
		in.Request == nil || in.Request.UID == "" {
		http.Error(w, "expected an admission.k8s.io/v1 AdmissionReview", http.StatusBadRequest)
		return
	}
	req := in.Request
	out := &response{UID: req.UID, Allowed: true}
	if req.Operation == "CREATE" && req.Namespace != "" && req.SubResource == "" {
		if req.Object == nil || req.Object.Metadata == nil {
			http.Error(w, "missing object metadata", http.StatusBadRequest)
			return
		}
		labels := req.Object.Metadata.Labels
		if _, present := labels[h.key]; !present {
			state := h.source.Current()
			canary := state.Available && h.distribution.Choose(state.Weight, req.DryRun)
			value := strconv.FormatBool(canary)
			patch := operation{Op: "add", Path: h.path, Value: value}
			if labels == nil {
				patch.Path = "/metadata/labels"
				patch.Value = map[string]string{h.key: value}
			}
			out.PatchType = "JSONPatch"
			out.Patch, _ = json.Marshal([]operation{patch}) // string or map[string]string only
			if !req.DryRun {
				if canary {
					h.canary.Add(1)
				} else {
					h.stable.Add(1)
				}
			}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(review{APIVersion: version, Kind: "AdmissionReview", Response: out})
}

func (h *Handler) Metrics(w http.ResponseWriter, _ *http.Request) {
	s := h.source.Current()
	up := 0
	if s.Available {
		up = 1
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, `# TYPE canary_router_provider_up gauge
canary_router_provider_up %d
# TYPE canary_router_weight_percent gauge
canary_router_weight_percent %d
# TYPE canary_router_assignments_total counter
canary_router_assignments_total{target="stable"} %d
canary_router_assignments_total{target="canary"} %d
`, up, s.Weight, h.stable.Load(), h.canary.Load())
}
