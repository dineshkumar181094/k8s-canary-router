package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/dineshkumar181094/k8s-canary-router/internal/admission"
)

const label = "canary-candidate"
const maxBody = 4 << 20

type rawObject map[string]json.RawMessage
type gateway struct {
	routingTable
	spread admission.Distributor
	client *http.Client
}
type review struct {
	APIVersion, Kind string
	Request          *struct {
		UID, Operation, Namespace, Name, SubResource string
		DryRun                                       bool
		Resource                                     struct{ Group, Version, Resource string }
		Object                                       struct {
			Metadata struct {
				Name   string
				Labels map[string]string
			}
		}
	}
}

// Preserve every unrecognized field, including large numeric values. The
// selected defaulter must see exactly the label that the API server will store.
func inject(body []byte, value string) ([]byte, json.RawMessage, error) {
	var root, request, obj, meta rawObject
	if json.Unmarshal(body, &root) != nil ||
		json.Unmarshal(root["request"], &request) != nil ||
		json.Unmarshal(request["object"], &obj) != nil ||
		json.Unmarshal(obj["metadata"], &meta) != nil || meta == nil {
		return nil, nil, errors.New("missing admission metadata")
	}
	var labels map[string]string
	if raw := meta["labels"]; raw != nil {
		if err := json.Unmarshal(raw, &labels); err != nil {
			return nil, nil, err
		}
	}
	op := map[string]any{"op": "add", "path": "/metadata/labels/" + label, "value": value}
	if labels == nil {
		labels = map[string]string{}
		op["path"] = "/metadata/labels"
		op["value"] = labels
	}
	labels[label] = value
	meta["labels"], _ = json.Marshal(labels)
	obj["metadata"], _ = json.Marshal(meta)
	request["object"], _ = json.Marshal(obj)
	root["request"], _ = json.Marshal(request)
	payload, err := json.Marshal(root)
	patch, _ := json.Marshal(op)
	return payload, patch, err
}

func combine(data []byte, uid string, first json.RawMessage) ([]byte, bool, error) {
	var envelope, response rawObject
	if json.Unmarshal(data, &envelope) != nil || json.Unmarshal(envelope["response"], &response) != nil || response == nil {
		return nil, false, errors.New("invalid webhook response")
	}
	var id string
	var allowed bool
	if json.Unmarshal(response["uid"], &id) != nil || id != uid || json.Unmarshal(response["allowed"], &allowed) != nil {
		return nil, false, errors.New("invalid response UID or verdict")
	}
	if !allowed || first == nil {
		return data, allowed, nil
	}
	ops := []json.RawMessage{first}
	if raw := response["patch"]; len(raw) > 0 {
		var patch []byte
		var rest []json.RawMessage
		if string(response["patchType"]) != `"JSONPatch"` || json.Unmarshal(raw, &patch) != nil || json.Unmarshal(patch, &rest) != nil {
			return nil, false, errors.New("invalid downstream JSON patch")
		}
		ops = append(ops, rest...)
	}
	patch, _ := json.Marshal(ops)
	response["patch"], _ = json.Marshal(patch)
	response["patchType"] = json.RawMessage(`"JSONPatch"`)
	envelope["response"], _ = json.Marshal(response)
	out, err := json.Marshal(envelope)
	return out, true, err
}

func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	state := g.live.Load()
	if state == nil || time.Since(state.Updated) > 5*time.Second {
		http.Error(w, "waiting for fresh routing state", http.StatusServiceUnavailable)
		return
	}
	if r.URL.Path == "/ready" && r.Method == http.MethodGet {
		w.WriteHeader(200)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "expected POST", 405)
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	var in review
	if err != nil || json.Unmarshal(data, &in) != nil || in.Kind != "AdmissionReview" || in.APIVersion != "admission.k8s.io/v1" || in.Request == nil || in.Request.UID == "" {
		http.Error(w, "invalid admission review", 400)
		return
	}
	req := in.Request
	resource := req.Resource
	app := resource.Group == "sparkoperator.k8s.io" && resource.Version == "v1beta2" && resource.Resource == "sparkapplications"
	pod := resource.Group == "" && resource.Version == "v1" && resource.Resource == "pods"
	if req.Namespace != "jobs" || req.SubResource != "" || (req.Operation != "CREATE" && req.Operation != "UPDATE") {
		http.Error(w, "unexpected admission scope", 400)
		return
	}
	var path string
	var first json.RawMessage
	value, exists := req.Object.Metadata.Labels[label]
	switch {
	case app && r.URL.Path == "/mutate":
		path = "/mutate-sparkoperator-k8s-io-v1beta2-sparkapplication"
		if !exists && req.Operation == "CREATE" {
			value = strconv.FormatBool(g.spread.Choose(state.Weight, req.DryRun))
			data, first, err = inject(data, value)
			if err != nil {
				http.Error(w, "invalid metadata", 400)
				return
			}
		}
	case app && r.URL.Path == "/validate":
		path = "/validate-sparkoperator-k8s-io-v1beta2-sparkapplication"
	case pod && r.URL.Path == "/pod" && req.Operation == "CREATE":
		path = "/mutate--v1-pod"
	default:
		http.Error(w, "unknown resource or path", 400)
		return
	}
	dest := state.Stable
	if value == "true" {
		dest = state.Candidate
	}
	if dest.Address == "" {
		http.Error(w, "waiting for candidate leader", 503)
		return
	}
	upstream, err := http.NewRequestWithContext(r.Context(), http.MethodPost, "https://"+dest.Address+path, bytes.NewReader(data))
	if err != nil {
		http.Error(w, "invalid endpoint", 500)
		return
	}
	upstream.Header.Set("Content-Type", "application/json")
	resp, err := g.client.Do(upstream)
	if err != nil {
		log.Printf("webhook call failed pod=%s: %v", dest.Pod, err)
		http.Error(w, "webhook unavailable", 502)
		return
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil || len(raw) > maxBody || resp.StatusCode != 200 {
		http.Error(w, "upstream failed", 502)
		return
	}
	out, allowed, err := combine(raw, req.UID, first)
	if err != nil {
		http.Error(w, "invalid admission response", 502)
		return
	}
	name := req.Name
	if name == "" {
		name = req.Object.Metadata.Name
	}
	log.Printf("admission path=%s name=%s label=%s pod=%s image=%s allowed=%t dry=%t uid=%s", r.URL.Path, name, value, dest.Pod, dest.Image, allowed, req.DryRun, req.UID)
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(out)
}

func serveGateway(ctx context.Context, k api) error {
	g := &gateway{client: verifiedClient("/tls/ca.crt", "spark-webhook.operators.svc", 5*time.Second)}
	go g.run(ctx, k)
	srv := &http.Server{Addr: ":8443", Handler: g, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 7 * time.Second,
		WriteTimeout: 9 * time.Second, TLSConfig: &tls.Config{MinVersion: tls.VersionTLS12}}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	if err := srv.ListenAndServeTLS("/tls/tls.crt", "/tls/tls.key"); !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("gateway: %w", err)
	}
	return nil
}
