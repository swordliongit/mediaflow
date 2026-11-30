package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/swordliongit/mediaflow/internal/storage"
)

const MaxUploadBytes = 2 << 30 // 2 GiB

// HTTPHandler serves uploads (gRPC is a poor fit for multi-gigabyte bodies), health and metrics.
func HTTPHandler(st storage.Store, ready func(context.Context) error, reg prometheus.Gatherer) http.Handler {
	mux := http.NewServeMux()

	// POST /v1/uploads?name=clip.mp4 with the raw file as the body. Streams straight to storage,
	// never buffering the file in memory. Returns the key to pass to SubmitJob.
	mux.HandleFunc("POST /v1/uploads", func(w http.ResponseWriter, r *http.Request) {
		name := path.Base(strings.ReplaceAll(r.URL.Query().Get("name"), "\\", "/"))
		if name == "." || name == "/" || name == "" {
			name = "source"
		}
		key := fmt.Sprintf("sources/%s/%s", uuid.NewString(), name)
		n, err := st.Put(r.Context(), key, http.MaxBytesReader(w, r.Body, MaxUploadBytes))
		if err != nil {
			http.Error(w, "upload failed", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"key": key, "size_bytes": n})
	})

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := ready(ctx); err != nil {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	return mux
}
