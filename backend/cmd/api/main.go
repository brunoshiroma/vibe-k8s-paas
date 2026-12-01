package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/vibe-k8s-paas/backend/internal/adapters/postgres"
	"github.com/vibe-k8s-paas/backend/internal/adapters/rabbitmq"
	"github.com/vibe-k8s-paas/backend/internal/k8sops"
)

func main() {
	key, err := decodeKey(os.Getenv("KUBECONFIG_ENCRYPTION_KEY"))
	if err != nil {
		log.Fatal("KUBECONFIG_ENCRYPTION_KEY must be base64 encoded")
	}
	control, err := newControlAPI(nil, os.Getenv("BOOTSTRAP_TOKEN"), key)
	if err != nil {
		log.Fatal(err)
	}
	if control.statusEvery, err = statusIntervalFromEnv(); err != nil {
		log.Fatal(err)
	}
	if control.gateway, err = k8sops.GatewayFromEnv(); err != nil {
		log.Fatal(err)
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		log.Fatal("DATABASE_URL is required")
	}
	queueURL := os.Getenv("RABBITMQ_URL")
	if queueURL == "" {
		log.Fatal("RABBITMQ_URL is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	store, err := postgres.OpenRegistry(ctx, dsn)
	if err != nil {
		log.Fatal("could not initialize PostgreSQL registry")
	}
	defer store.Close()
	control.store = store
	queue, err := openQueue(queueURL, env("RABBITMQ_QUEUE", "vibe.jobs"))
	if err != nil {
		log.Fatal(err)
	}
	defer queue.Close()
	control.queue = queue
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", healthHandler)
	mux.Handle("/api/v1/", control.routes())

	port := env("PORT", "8080")
	server := &http.Server{
		Addr:              ":" + port,
		Handler:           withHeaders(mux),
		ReadHeaderTimeout: 10 * time.Second,
	}
	log.Printf("api listening on %s", server.Addr)
	log.Fatal(server.ListenAndServe())
}

// openQueue retries briefly so that the API can start next to a broker that is
// still booting. Compose also gates startup on the broker healthcheck.
func openQueue(url, name string) (*rabbitmq.Queue, error) {
	var err error
	for attempt := 1; attempt <= 10; attempt++ {
		var queue *rabbitmq.Queue
		queue, err = rabbitmq.Open(url, name)
		if err == nil {
			return queue, nil
		}
		log.Printf("rabbitmq not ready (attempt %d/10): %v", attempt, err)
		time.Sleep(2 * time.Second)
	}
	return nil, fmt.Errorf("could not connect to RabbitMQ: %w", err)
}

func withHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		id := correlationID(r)
		r.Header.Set("X-Correlation-ID", id)
		w.Header().Set("X-Correlation-ID", id)
		next.ServeHTTP(w, r)
	})
}

func correlationID(r *http.Request) string {
	id := r.Header.Get("X-Correlation-ID")
	if len(id) > 0 && len(id) <= 128 && strings.Trim(id, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.") == "" {
		return id
	}
	return time.Now().UTC().Format("20060102150405.000000000")
}

func healthHandler(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": "api"})
}

func apiHandler(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1")
	switch {
	case path == "/healthz" && r.Method == http.MethodGet:
		healthHandler(w, r)
	case path == "/organizations" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{"items": []any{}})
	case path == "/clusters" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{"items": []any{}})
	case path == "/projects" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{"items": []any{}})
	case path == "/jobs" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{"items": []any{}})
	default:
		writeProblem(w, r, http.StatusNotFound, "Resource not found", "No API route matches this request")
	}
}

func writeProblem(w http.ResponseWriter, r *http.Request, status int, title, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	writeJSON(w, status, map[string]any{
		"type": "about:blank", "title": title, "status": status,
		"detail": detail, "instance": r.URL.Path,
	})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("failed to write JSON response: %T", err)
	}
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
