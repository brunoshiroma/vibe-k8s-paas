package main

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	kubeadapter "github.com/vibe-k8s-paas/backend/internal/adapters/kubernetes"
	"github.com/vibe-k8s-paas/backend/internal/adapters/postgres"
	"github.com/vibe-k8s-paas/backend/internal/domain"
	"github.com/vibe-k8s-paas/backend/internal/jobs"
	"github.com/vibe-k8s-paas/backend/internal/k8sops"
	"github.com/vibe-k8s-paas/backend/internal/ports"
	"k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

type registry interface {
	UserByToken(context.Context, []byte) (string, error)
	CreateUser(context.Context, string, string, []byte, string, string) error
	DeleteUser(context.Context, string, string, string) error
	CreateCluster(context.Context, string, string, []byte, string, string) error
	UpdateKubeconfig(context.Context, string, []byte, string, string) error
	DeleteCluster(context.Context, string, string, string) error
	Clusters(context.Context, string, bool) ([]postgres.Cluster, error)
	Kubeconfig(context.Context, string) ([]byte, error)
	Role(context.Context, string, string) (string, error)
	Grant(context.Context, string, string, string, string, string) error
	Revoke(context.Context, string, string, string, string) error
	CreateJob(context.Context, domain.Job) error
	Job(context.Context, string) (domain.Job, error)
	FinishJob(context.Context, string, string, json.RawMessage, string) error
}

type controlAPI struct {
	store         registry
	queue         ports.JobQueue
	adminHash     [32]byte
	cipher        cipher.AEAD
	client        func([]byte) (kubernetes.Interface, error)
	dynamicClient func([]byte) (dynamic.Interface, error)
	statusEvery   time.Duration
	gateway       k8sops.Gateway
}

// unavailableQueue keeps the API safe to construct in tests and fails closed
// when no queue was wired.
type unavailableQueue struct{}

func (unavailableQueue) Publish(context.Context, domain.Job) error {
	return errors.New("job queue is not configured")
}
func (unavailableQueue) Close() error { return nil }

type identity struct {
	id     string
	global bool
}

func newControlAPI(store registry, token string, key []byte) (*controlAPI, error) {
	if len(token) < 32 {
		return nil, errors.New("BOOTSTRAP_TOKEN must contain at least 32 characters")
	}
	if len(key) != 32 {
		return nil, errors.New("KUBECONFIG_ENCRYPTION_KEY must decode to 32 bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &controlAPI{
		store: store, queue: unavailableQueue{}, adminHash: sha256.Sum256([]byte(token)), cipher: gcm,
		client:        func(b []byte) (kubernetes.Interface, error) { return kubeadapter.Client(b) },
		dynamicClient: func(b []byte) (dynamic.Interface, error) { return kubeadapter.DynamicClient(b) },
		statusEvery:   defaultStatusInterval,
		gateway:       k8sops.DefaultGateway,
	}, nil
}

func (a *controlAPI) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/clusters", a.authenticate(a.listClusters))
	mux.HandleFunc("POST /api/v1/clusters", a.authenticate(a.createCluster))
	mux.HandleFunc("DELETE /api/v1/clusters/{cluster}", a.authenticate(a.deleteCluster))
	mux.HandleFunc("PUT /api/v1/clusters/{cluster}/kubeconfig", a.authenticate(a.updateKubeconfig))
	mux.HandleFunc("POST /api/v1/users", a.authenticate(a.createUser))
	mux.HandleFunc("DELETE /api/v1/users/{user}", a.authenticate(a.deleteUser))
	mux.HandleFunc("PUT /api/v1/clusters/{cluster}/permissions/{user}", a.authenticate(a.grant))
	mux.HandleFunc("DELETE /api/v1/clusters/{cluster}/permissions/{user}", a.authenticate(a.revoke))
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/services", a.authenticate(a.resources))
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/deployments", a.authenticate(a.resources))
	mux.HandleFunc("POST /api/v1/clusters/{cluster}/deployments", a.authenticate(a.createDeployment))
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/pods", a.authenticate(a.resources))
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/namespaces", a.authenticate(a.namespaces))
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/status", a.authenticate(a.clusterStatus))
	mux.HandleFunc("GET /api/v1/clusters/{cluster}/routes", a.authenticate(a.listRoutes))
	mux.HandleFunc("POST /api/v1/clusters/{cluster}/routes", a.authenticate(a.createRoute))
	mux.HandleFunc("PUT /api/v1/clusters/{cluster}/namespaces/{namespace}/routes/{route}", a.authenticate(a.updateRoute))
	mux.HandleFunc("DELETE /api/v1/clusters/{cluster}/namespaces/{namespace}/routes/{route}", a.authenticate(a.deleteRoute))
	mux.HandleFunc("GET /api/v1/jobs/{job}", a.authenticate(a.getJob))
	mux.HandleFunc("/api/v1/", apiHandler)
	return mux
}

func (a *controlAPI) authenticate(next func(http.ResponseWriter, *http.Request, identity)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		header := strings.Fields(r.Header.Get("Authorization"))
		if len(header) != 2 || !strings.EqualFold(header[0], "Bearer") || len(header[1]) > 512 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeProblem(w, r, http.StatusUnauthorized, "Unauthorized", "A valid bearer token is required")
			return
		}
		hash := sha256.Sum256([]byte(header[1]))
		if subtle.ConstantTimeCompare(hash[:], a.adminHash[:]) == 1 {
			next(w, r, identity{id: "bootstrap", global: true})
			return
		}
		id, err := a.store.UserByToken(r.Context(), hash[:])
		if errors.Is(err, postgres.ErrNotFound) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeProblem(w, r, http.StatusUnauthorized, "Unauthorized", "A valid bearer token is required")
			return
		}
		if err != nil {
			a.fail(w, r, err)
			return
		}
		next(w, r, identity{id: id})
	}
}

func (a *controlAPI) allowed(w http.ResponseWriter, r *http.Request, who identity, admin bool) bool {
	required := "read"
	if admin {
		required = "admin"
	}
	return a.allowedRole(w, r, who, required)
}

func (a *controlAPI) allowedRole(w http.ResponseWriter, r *http.Request, who identity, required string) bool {
	if who.global {
		return true
	}
	role, err := a.store.Role(r.Context(), who.id, r.PathValue("cluster"))
	if errors.Is(err, postgres.ErrNotFound) || (err == nil && ((required == "admin" && role != "admin") || (required == "write" && role != "write" && role != "admin"))) {
		writeProblem(w, r, http.StatusForbidden, "Forbidden", "Insufficient cluster permissions")
		return false
	}
	if err != nil {
		a.fail(w, r, err)
		return false
	}
	return true
}

func (a *controlAPI) createDeployment(w http.ResponseWriter, r *http.Request, who identity) {
	if !a.allowedRole(w, r, who, "write") {
		return
	}
	input := jobs.DeploymentSpec{Name: "nginx", Namespace: "default", Image: "nginx:stable", Replicas: 1, Port: 80}
	if !decode(w, r, &input) {
		return
	}
	spec := k8sops.DeploymentSpec{Name: input.Name, Namespace: input.Namespace, Image: input.Image, Replicas: input.Replicas, Port: input.Port}
	if err := spec.Validate(); err != nil {
		writeProblem(w, r, http.StatusBadRequest, "Invalid deployment", err.Error())
		return
	}
	payload, err := jobs.Marshal(input)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	a.enqueue(w, r, who, jobs.TypeDeploymentCreate, payload)
}

// enqueue persists a job and publishes it to the durable queue. The response is
// only sent after the broker confirms the message, so a 202 always means the
// worker will eventually see the job.
func (a *controlAPI) enqueue(w http.ResponseWriter, r *http.Request, who identity, jobType string, payload json.RawMessage) {
	id, err := randomHex(16)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	job := domain.Job{
		ID: id, ClusterID: r.PathValue("cluster"), Type: jobType, Status: domain.JobQueued,
		Actor: who.id, CorrelationID: correlationID(r), Payload: payload, CreatedAt: time.Now().UTC(),
	}
	if err := a.store.CreateJob(r.Context(), job); err != nil {
		a.fail(w, r, err)
		return
	}
	// Publish independently of the client connection: a disconnect must not
	// leave a persisted job that was never delivered.
	publishCtx, publishCancel := context.WithTimeout(context.WithoutCancel(r.Context()), 10*time.Second)
	defer publishCancel()
	if err := a.queue.Publish(publishCtx, job); err != nil {
		log.Printf("job publish failed: correlation_id=%s job=%s error_type=%T", correlationID(r), id, err)
		finishCtx, finishCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer finishCancel()
		if err := a.store.FinishJob(finishCtx, id, domain.JobFailed, nil, "The job could not be queued; retry later"); err != nil {
			log.Printf("could not mark unpublished job %s as failed: %v", id, err)
		}
		writeProblem(w, r, http.StatusServiceUnavailable, "Queue unavailable", "The job could not be queued; retry later")
		return
	}
	w.Header().Set("Location", "/api/v1/jobs/"+id)
	writeJSON(w, http.StatusAccepted, job)
}

func (a *controlAPI) getJob(w http.ResponseWriter, r *http.Request, who identity) {
	job, err := a.store.Job(r.Context(), r.PathValue("job"))
	if errors.Is(err, postgres.ErrNotFound) {
		writeProblem(w, r, http.StatusNotFound, "Not found", "Job not found")
		return
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if !who.global {
		if _, err := a.store.Role(r.Context(), who.id, job.ClusterID); errors.Is(err, postgres.ErrNotFound) {
			// Do not reveal the existence of jobs in clusters the caller cannot read.
			writeProblem(w, r, http.StatusNotFound, "Not found", "Job not found")
			return
		} else if err != nil {
			a.fail(w, r, err)
			return
		}
	}
	writeJSON(w, http.StatusOK, job)
}

func globalOnly(w http.ResponseWriter, r *http.Request, who identity) bool {
	if !who.global {
		writeProblem(w, r, http.StatusForbidden, "Forbidden", "Global administrator required")
		return false
	}
	return true
}

func (a *controlAPI) listClusters(w http.ResponseWriter, r *http.Request, who identity) {
	items, err := a.store.Clusters(r.Context(), who.id, who.global)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (a *controlAPI) createUser(w http.ResponseWriter, r *http.Request, who identity) {
	if !globalOnly(w, r, who) {
		return
	}
	var input struct {
		Name string `json:"name"`
	}
	if !decode(w, r, &input) {
		return
	}
	if !validName(input.Name) {
		writeProblem(w, r, http.StatusBadRequest, "Invalid name", "Name must contain 1 to 128 characters")
		return
	}
	id, err := randomHex(16)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	token, err := randomHex(32)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	hash := sha256.Sum256([]byte(token))
	if err := a.store.CreateUser(r.Context(), id, input.Name, hash[:], who.id, correlationID(r)); err != nil {
		a.fail(w, r, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusCreated, map[string]string{"id": id, "name": input.Name, "token": token})
}

func (a *controlAPI) deleteUser(w http.ResponseWriter, r *http.Request, who identity) {
	if !globalOnly(w, r, who) {
		return
	}
	if err := a.store.DeleteUser(r.Context(), r.PathValue("user"), who.id, correlationID(r)); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *controlAPI) createCluster(w http.ResponseWriter, r *http.Request, who identity) {
	if !globalOnly(w, r, who) {
		return
	}
	var input struct {
		Name       string `json:"name"`
		Kubeconfig string `json:"kubeconfig"`
	}
	if !decode(w, r, &input) {
		return
	}
	if !validName(input.Name) || input.Kubeconfig == "" {
		writeProblem(w, r, http.StatusBadRequest, "Invalid cluster", "Name and kubeconfig are required")
		return
	}
	id, err := randomHex(16)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	encrypted, ok := a.encryptKubeconfig(w, r, id, input.Kubeconfig)
	if !ok {
		return
	}
	if err := a.store.CreateCluster(r.Context(), id, input.Name, encrypted, who.id, correlationID(r)); err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, postgres.Cluster{ID: id, Name: input.Name})
}

func (a *controlAPI) updateKubeconfig(w http.ResponseWriter, r *http.Request, who identity) {
	if !globalOnly(w, r, who) {
		return
	}
	var input struct {
		Kubeconfig string `json:"kubeconfig"`
	}
	if !decode(w, r, &input) {
		return
	}
	id := r.PathValue("cluster")
	encrypted, ok := a.encryptKubeconfig(w, r, id, input.Kubeconfig)
	if !ok {
		return
	}
	if err := a.store.UpdateKubeconfig(r.Context(), id, encrypted, who.id, correlationID(r)); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *controlAPI) encryptKubeconfig(w http.ResponseWriter, r *http.Request, id, config string) ([]byte, bool) {
	if config == "" {
		writeProblem(w, r, http.StatusBadRequest, "Invalid kubeconfig", "Kubeconfig is required")
		return nil, false
	}
	if _, err := a.client([]byte(config)); err != nil {
		writeProblem(w, r, http.StatusBadRequest, "Invalid kubeconfig", "Use a self-contained HTTPS kubeconfig without plugins or file references")
		return nil, false
	}
	nonce := make([]byte, a.cipher.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		a.fail(w, r, err)
		return nil, false
	}
	return a.cipher.Seal(nonce, nonce, []byte(config), []byte(id)), true
}

func (a *controlAPI) deleteCluster(w http.ResponseWriter, r *http.Request, who identity) {
	if !globalOnly(w, r, who) {
		return
	}
	if err := a.store.DeleteCluster(r.Context(), r.PathValue("cluster"), who.id, correlationID(r)); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *controlAPI) grant(w http.ResponseWriter, r *http.Request, who identity) {
	if !a.allowed(w, r, who, true) {
		return
	}
	var input struct {
		Role string `json:"role"`
	}
	if !decode(w, r, &input) {
		return
	}
	if input.Role != "read" && input.Role != "write" && input.Role != "admin" {
		writeProblem(w, r, http.StatusBadRequest, "Invalid role", "Role must be read, write or admin")
		return
	}
	if err := a.store.Grant(r.Context(), r.PathValue("cluster"), r.PathValue("user"), input.Role, who.id, correlationID(r)); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *controlAPI) revoke(w http.ResponseWriter, r *http.Request, who identity) {
	if !a.allowed(w, r, who, true) {
		return
	}
	if err := a.store.Revoke(r.Context(), r.PathValue("cluster"), r.PathValue("user"), who.id, correlationID(r)); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *controlAPI) resources(w http.ResponseWriter, r *http.Request, who identity) {
	if !a.allowed(w, r, who, false) {
		return
	}
	namespace := r.URL.Query().Get("namespace")
	if namespace != "" && len(validation.ValidateNamespaceName(namespace, false)) != 0 {
		writeProblem(w, r, http.StatusBadRequest, "Invalid namespace", "Namespace must be a Kubernetes namespace name")
		return
	}
	client, ok := a.kubernetesClient(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	items, err := listResources(ctx, client, namespace, r.URL.Path)
	if err != nil {
		log.Printf("kubernetes list failed: correlation_id=%s error_type=%T", correlationID(r), err)
		writeProblem(w, r, http.StatusBadGateway, "Kubernetes request failed", kubernetesErrorDetail(err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (a *controlAPI) namespaces(w http.ResponseWriter, r *http.Request, who identity) {
	if !a.allowed(w, r, who, false) {
		return
	}
	client, ok := a.kubernetesClient(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	items, err := listNamespaces(ctx, client)
	if err != nil {
		log.Printf("kubernetes namespace list failed: correlation_id=%s error_type=%T", correlationID(r), err)
		writeProblem(w, r, http.StatusBadGateway, "Kubernetes request failed", kubernetesErrorDetail(err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (a *controlAPI) kubernetesClient(w http.ResponseWriter, r *http.Request) (kubernetes.Interface, bool) {
	config, ok := a.clusterConfig(w, r)
	if !ok {
		return nil, false
	}
	client, err := a.client(config)
	if err != nil {
		a.fail(w, r, err)
		return nil, false
	}
	return client, true
}

func (a *controlAPI) clusterConfig(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	encrypted, err := a.store.Kubeconfig(r.Context(), r.PathValue("cluster"))
	if err != nil {
		a.fail(w, r, err)
		return nil, false
	}
	if len(encrypted) < a.cipher.NonceSize() {
		a.fail(w, r, errors.New("invalid encrypted kubeconfig"))
		return nil, false
	}
	nonce := encrypted[:a.cipher.NonceSize()]
	config, err := a.cipher.Open(nil, nonce, encrypted[a.cipher.NonceSize():], []byte(r.PathValue("cluster")))
	if err != nil {
		a.fail(w, r, err)
		return nil, false
	}
	return config, true
}

func kubernetesErrorDetail(err error) string { return k8sops.DescribeError(err) }

func listNamespaces(ctx context.Context, client kubernetes.Interface) ([]string, error) {
	items := []string{}
	opts := metav1.ListOptions{Limit: 500}
	for {
		page, err := client.CoreV1().Namespaces().List(ctx, opts)
		if err != nil {
			return nil, err
		}
		for _, item := range page.Items {
			items = append(items, item.Name)
		}
		opts.Continue = page.Continue
		if opts.Continue == "" {
			return items, nil
		}
	}
}

type resource struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	Status    string `json:"status,omitempty"`
	Ready     int32  `json:"ready"`
	Replicas  int32  `json:"replicas"`
	Type      string `json:"type,omitempty"`
	ClusterIP string `json:"clusterIP,omitempty"`
}

func listResources(ctx context.Context, client kubernetes.Interface, namespace, path string) ([]resource, error) {
	items := []resource{}
	opts := metav1.ListOptions{Limit: 500}
	for {
		switch {
		case strings.HasSuffix(path, "/services"):
			page, err := client.CoreV1().Services(namespace).List(ctx, opts)
			if err != nil {
				return nil, err
			}
			for _, item := range page.Items {
				items = append(items, resource{Name: item.Name, Namespace: item.Namespace, Type: string(item.Spec.Type), ClusterIP: item.Spec.ClusterIP})
			}
			opts.Continue = page.Continue
		case strings.HasSuffix(path, "/deployments"):
			page, err := client.AppsV1().Deployments(namespace).List(ctx, opts)
			if err != nil {
				return nil, err
			}
			for _, item := range page.Items {
				var replicas int32
				if item.Spec.Replicas != nil {
					replicas = *item.Spec.Replicas
				}
				items = append(items, resource{Name: item.Name, Namespace: item.Namespace, Ready: item.Status.ReadyReplicas, Replicas: replicas})
			}
			opts.Continue = page.Continue
		case strings.HasSuffix(path, "/pods"):
			page, err := client.CoreV1().Pods(namespace).List(ctx, opts)
			if err != nil {
				return nil, err
			}
			for _, item := range page.Items {
				items = append(items, resource{Name: item.Name, Namespace: item.Namespace, Status: string(item.Status.Phase)})
			}
			opts.Continue = page.Continue
		default:
			return nil, errors.New("unsupported resource")
		}
		if opts.Continue == "" {
			return items, nil
		}
	}
}

func (a *controlAPI) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, postgres.ErrNotFound):
		writeProblem(w, r, http.StatusNotFound, "Not found", "Resource not found")
	case errors.Is(err, postgres.ErrConflict):
		writeProblem(w, r, http.StatusConflict, "Conflict", "A resource with that name already exists")
	default:
		log.Printf("control operation failed: correlation_id=%s error_type=%T", correlationID(r), err)
		writeProblem(w, r, http.StatusInternalServerError, "Internal error", "The operation could not be completed")
	}
}

func decode(w http.ResponseWriter, r *http.Request, value any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(value); err != nil {
		writeProblem(w, r, http.StatusBadRequest, "Invalid request", "Expected a valid JSON object of at most 1 MiB")
		return false
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		writeProblem(w, r, http.StatusBadRequest, "Invalid request", "Expected a single JSON object")
		return false
	}
	return true
}

func validName(s string) bool { return len(strings.TrimSpace(s)) > 0 && len(s) <= 128 }

func randomHex(size int) (string, error) {
	b := make([]byte, size)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func decodeKey(s string) ([]byte, error) {
	return base64.StdEncoding.DecodeString(s)
}
