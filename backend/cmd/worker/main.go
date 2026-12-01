package main

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	kubeadapter "github.com/vibe-k8s-paas/backend/internal/adapters/kubernetes"
	"github.com/vibe-k8s-paas/backend/internal/adapters/postgres"
	"github.com/vibe-k8s-paas/backend/internal/adapters/rabbitmq"
	"github.com/vibe-k8s-paas/backend/internal/domain"
	"github.com/vibe-k8s-paas/backend/internal/jobs"
	"github.com/vibe-k8s-paas/backend/internal/k8sops"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

var (
	errDecrypt        = errors.New("cluster credentials could not be decrypted")
	errInvalidPayload = errors.New("invalid job payload")
)

// jobStore is the subset of the registry used by the worker.
type jobStore interface {
	StartJob(context.Context, string) (bool, error)
	FinishJob(context.Context, string, string, json.RawMessage, string) error
	Kubeconfig(context.Context, string) ([]byte, error)
}

type worker struct {
	store   jobStore
	cipher  cipher.AEAD
	gateway k8sops.Gateway
	client  func([]byte) (kubernetes.Interface, error)
	dynamic func([]byte) (dynamic.Interface, error)
}

func main() {
	key, err := decodeKey(os.Getenv("KUBECONFIG_ENCRYPTION_KEY"))
	if err != nil || len(key) != 32 {
		log.Fatal("KUBECONFIG_ENCRYPTION_KEY must be base64 encoded and decode to 32 bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		log.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		log.Fatal(err)
	}
	gateway, err := k8sops.GatewayFromEnv()
	if err != nil {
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
	queueName := env("RABBITMQ_QUEUE", "vibe.jobs")

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	store, err := postgres.OpenRegistry(ctx, dsn)
	cancel()
	if err != nil {
		log.Fatal("could not initialize PostgreSQL registry")
	}
	defer store.Close()
	queue, err := openQueue(queueURL, queueName)
	if err != nil {
		log.Fatal(err)
	}
	defer queue.Close()

	w := &worker{
		store: store, cipher: gcm, gateway: gateway,
		client:  func(b []byte) (kubernetes.Interface, error) { return kubeadapter.Client(b) },
		dynamic: kubeadapter.DynamicClient,
	}
	runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Printf("worker starting; queue=%s", queueName)
	for runCtx.Err() == nil {
		err := queue.Consume(runCtx, 1, w.handle)
		if err == nil {
			break
		}
		log.Printf("job consumer stopped: %v; reconnecting in 5s", err)
		select {
		case <-runCtx.Done():
		case <-time.After(5 * time.Second):
		}
	}
	log.Print("worker stopped")
}

// handle never returns an error for a Kubernetes failure: the job is marked as
// failed and the message is acknowledged. Errors are returned only when the
// job could not be claimed or its outcome could not be recorded, so that the
// broker can redeliver the message once.
func (w *worker) handle(ctx context.Context, job domain.Job) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	claimed, err := w.store.StartJob(ctx, job.ID)
	if errors.Is(err, postgres.ErrNotFound) {
		log.Printf("job %s no longer exists; discarding", job.ID)
		return nil
	}
	if err != nil {
		log.Printf("could not claim job %s: %v", job.ID, err)
		return err
	}
	if !claimed {
		// A duplicate delivery, or the job was already finished.
		return nil
	}
	result, execErr := w.execute(ctx, job)
	if execErr != nil {
		detail := failureDetail(execErr)
		log.Printf("job %s (%s) failed: error_type=%T", job.ID, job.Type, execErr)
		w.finish(ctx, job.ID, domain.JobFailed, nil, detail)
		return nil
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		log.Printf("job %s (%s) produced an invalid result: %v", job.ID, job.Type, err)
		w.finish(ctx, job.ID, domain.JobFailed, nil, "The job result could not be encoded")
		return nil
	}
	w.finish(ctx, job.ID, domain.JobSucceeded, encoded, "")
	log.Printf("job %s (%s) succeeded", job.ID, job.Type)
	return nil
}

// finish retries transient registry failures so that a succeeded or failed job
// is not left stuck in the running state.
func (w *worker) finish(ctx context.Context, id, status string, result json.RawMessage, message string) {
	// Decouple the terminal update from shutdown: a cancelled consume context
	// must not leave a finished job stuck in the running state.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		err = w.store.FinishJob(ctx, id, status, result, message)
		if err == nil {
			return
		}
		select {
		case <-ctx.Done():
			log.Printf("could not record job %s as %s: %v", id, status, err)
			return
		case <-time.After(time.Duration(attempt+1) * time.Second):
		}
	}
	log.Printf("could not record job %s as %s after retries: %v", id, status, err)
}

func (w *worker) execute(ctx context.Context, job domain.Job) (any, error) {
	encrypted, err := w.store.Kubeconfig(ctx, job.ClusterID)
	if err != nil {
		return nil, err
	}
	if len(encrypted) < w.cipher.NonceSize() {
		return nil, errDecrypt
	}
	nonce := encrypted[:w.cipher.NonceSize()]
	kubeconfig, err := w.cipher.Open(nil, nonce, encrypted[w.cipher.NonceSize():], []byte(job.ClusterID))
	if err != nil {
		return nil, errDecrypt
	}
	client, err := w.client(kubeconfig)
	if err != nil {
		return nil, err
	}
	switch job.Type {
	case jobs.TypeDeploymentCreate:
		var spec jobs.DeploymentSpec
		if err := json.Unmarshal(job.Payload, &spec); err != nil {
			return nil, fmt.Errorf("%w: %v", errInvalidPayload, err)
		}
		return k8sops.CreateDeployment(ctx, client, k8sops.DeploymentSpec{
			Name: spec.Name, Namespace: spec.Namespace, Image: spec.Image, Replicas: spec.Replicas, Port: spec.Port,
		})
	case jobs.TypeRouteCreate, jobs.TypeRouteUpdate:
		var spec jobs.RouteSpec
		if err := json.Unmarshal(job.Payload, &spec); err != nil {
			return nil, fmt.Errorf("%w: %v", errInvalidPayload, err)
		}
		dyn, err := w.dynamic(kubeconfig)
		if err != nil {
			return nil, err
		}
		return k8sops.SaveRoute(ctx, client, dyn, w.gateway, k8sops.RouteInput{
			Name: spec.Name, Namespace: spec.Namespace, Hostname: spec.Hostname, Deployment: spec.Deployment,
			ServicePort: spec.ServicePort, TargetPort: spec.TargetPort,
		}, job.Type == jobs.TypeRouteUpdate)
	case jobs.TypeRouteDelete:
		var spec jobs.RouteDelete
		if err := json.Unmarshal(job.Payload, &spec); err != nil {
			return nil, fmt.Errorf("%w: %v", errInvalidPayload, err)
		}
		dyn, err := w.dynamic(kubeconfig)
		if err != nil {
			return nil, err
		}
		if err := k8sops.DeleteRoute(ctx, dyn, spec.Namespace, spec.Name); err != nil {
			return nil, err
		}
		return map[string]string{"namespace": spec.Namespace, "name": spec.Name, "deleted": "true"}, nil
	default:
		return nil, fmt.Errorf("%w: unknown job type %q", errInvalidPayload, job.Type)
	}
}

func failureDetail(err error) string {
	switch {
	case errors.Is(err, errDecrypt):
		return "The cluster credentials could not be decrypted; check KUBECONFIG_ENCRYPTION_KEY"
	case errors.Is(err, errInvalidPayload):
		return "The job payload is invalid"
	case errors.Is(err, postgres.ErrNotFound):
		return "The cluster is no longer registered"
	default:
		return k8sops.DescribeError(err)
	}
}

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

func decodeKey(s string) ([]byte, error) {
	return base64.StdEncoding.DecodeString(s)
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
