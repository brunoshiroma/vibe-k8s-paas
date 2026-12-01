package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/vibe-k8s-paas/backend/internal/domain"
)

func integrationQueue(t *testing.T) *Queue {
	t.Helper()
	url := os.Getenv("RABBITMQ_TEST_URL")
	if url == "" {
		t.Skip("RABBITMQ_TEST_URL is not set")
	}
	q, err := Open(url, fmt.Sprintf("vibe.test.%d", time.Now().UnixNano()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		q.mu.Lock()
		if q.ch != nil {
			_, _ = q.ch.QueueDelete(q.name, false, false, false)
		}
		q.mu.Unlock()
		_ = q.Close()
	})
	return q
}

func TestIntegrationPublishConsume(t *testing.T) {
	q := integrationQueue(t)
	ctx, cancel := context.WithCancel(context.Background())
	var mu sync.Mutex
	var got []string
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = q.Consume(ctx, 1, func(_ context.Context, job domain.Job) error {
			mu.Lock()
			got = append(got, job.ID)
			count := len(got)
			mu.Unlock()
			if count == 2 {
				cancel()
			}
			return nil
		})
	}()
	for _, id := range []string{"job-a", "job-b"} {
		if err := q.Publish(context.Background(), domain.Job{ID: id, ClusterID: "cluster", Type: "deployment.create", Payload: json.RawMessage(`{"name":"x"}`)}); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for jobs")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 || got[0] != "job-a" || got[1] != "job-b" {
		t.Fatalf("received %v", got)
	}
}

func TestIntegrationHandlerErrorRequeuesOnce(t *testing.T) {
	q := integrationQueue(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mu sync.Mutex
	badCalls := 0
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = q.Consume(ctx, 1, func(_ context.Context, job domain.Job) error {
			mu.Lock()
			defer mu.Unlock()
			if job.ID == "bad" {
				badCalls++
				return errors.New("transient")
			}
			cancel()
			return nil
		})
	}()
	for _, id := range []string{"bad", "good"} {
		if err := q.Publish(context.Background(), domain.Job{ID: id, ClusterID: "cluster", Type: "deployment.create", Payload: json.RawMessage(`{}`)}); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for jobs")
	}
	mu.Lock()
	defer mu.Unlock()
	if badCalls != 2 {
		t.Fatalf("failing handler called %d times, want 2", badCalls)
	}
}
