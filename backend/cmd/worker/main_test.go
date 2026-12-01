package main

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/json"
	"errors"
	"testing"

	"github.com/vibe-k8s-paas/backend/internal/domain"
	"github.com/vibe-k8s-paas/backend/internal/jobs"
	"github.com/vibe-k8s-paas/backend/internal/k8sops"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

type fakeStore struct {
	kubeconfig    []byte
	claimed       bool
	startErr      error
	finishStatus  string
	finishResult  json.RawMessage
	finishMessage string
	finishErr     error
	finished      bool
}

func (s *fakeStore) StartJob(context.Context, string) (bool, error) {
	return s.claimed, s.startErr
}
func (s *fakeStore) FinishJob(_ context.Context, _ string, status string, result json.RawMessage, message string) error {
	if s.finishErr != nil {
		return s.finishErr
	}
	s.finished = true
	s.finishStatus = status
	s.finishResult = result
	s.finishMessage = message
	return nil
}
func (s *fakeStore) Kubeconfig(context.Context, string) ([]byte, error) { return s.kubeconfig, nil }

func testCipher(t *testing.T) cipher.AEAD {
	t.Helper()
	block, err := aes.NewCipher(bytes.Repeat([]byte{3}, 32))
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	return gcm
}

func encryptedConfig(gcm cipher.AEAD, clusterID, config string) []byte {
	nonce := make([]byte, gcm.NonceSize())
	return gcm.Seal(nonce, nonce, []byte(config), []byte(clusterID))
}

func newTestWorker(t *testing.T, store *fakeStore, client kubernetes.Interface) *worker {
	t.Helper()
	return &worker{
		store: store, cipher: testCipher(t), gateway: k8sops.DefaultGateway,
		client:  func([]byte) (kubernetes.Interface, error) { return client, nil },
		dynamic: func([]byte) (dynamic.Interface, error) { return nil, errors.New("not used") },
	}
}

func TestHandleDeploymentCreate(t *testing.T) {
	store := &fakeStore{claimed: true}
	client := fake.NewSimpleClientset()
	w := newTestWorker(t, store, client)
	store.kubeconfig = encryptedConfig(w.cipher, "cluster", "config")
	payload, err := jobs.Marshal(jobs.DeploymentSpec{Name: "nginx", Namespace: "default", Image: "nginx:stable", Replicas: 1, Port: 80})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.handle(context.Background(), domain.Job{ID: "job-1", ClusterID: "cluster", Type: jobs.TypeDeploymentCreate, Payload: payload}); err != nil {
		t.Fatal(err)
	}
	if !store.finished || store.finishStatus != domain.JobSucceeded {
		t.Fatalf("finish: %+v", store)
	}
	deployment, err := client.AppsV1().Deployments("default").Get(context.Background(), "nginx", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if *deployment.Spec.Replicas != 1 || deployment.Spec.Template.Spec.Containers[0].Image != "nginx:stable" {
		t.Fatalf("deployment: %+v", deployment.Spec)
	}
	var result k8sops.Resource
	if err := json.Unmarshal(store.finishResult, &result); err != nil || result.Name != "nginx" {
		t.Fatalf("result: %s %v", store.finishResult, err)
	}
}

func TestHandleDeploymentFailureIsSanitized(t *testing.T) {
	store := &fakeStore{claimed: true}
	client := fake.NewSimpleClientset(&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "taken", Namespace: "default"}})
	client.PrependReactor("create", "deployments", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("upstream secret-host detail")
	})
	w := newTestWorker(t, store, client)
	store.kubeconfig = encryptedConfig(w.cipher, "cluster", "config")
	payload, _ := jobs.Marshal(jobs.DeploymentSpec{Name: "nginx", Namespace: "default", Image: "nginx", Replicas: 1, Port: 80})
	if err := w.handle(context.Background(), domain.Job{ID: "job-2", ClusterID: "cluster", Type: jobs.TypeDeploymentCreate, Payload: payload}); err != nil {
		t.Fatal(err)
	}
	if store.finishStatus != domain.JobFailed || store.finishMessage == "" || bytes.Contains([]byte(store.finishMessage), []byte("secret-host")) {
		t.Fatalf("failure: %+v", store)
	}
}

func TestHandleIgnoresDuplicateDelivery(t *testing.T) {
	store := &fakeStore{claimed: false}
	w := newTestWorker(t, store, fake.NewSimpleClientset())
	if err := w.handle(context.Background(), domain.Job{ID: "job-3", ClusterID: "cluster", Type: jobs.TypeDeploymentCreate}); err != nil {
		t.Fatal(err)
	}
	if store.finished {
		t.Fatal("duplicate delivery finished a job")
	}
}

func TestFailureDetail(t *testing.T) {
	if detail := failureDetail(errDecrypt); detail == "" || detail == k8sops.DescribeError(errDecrypt) {
		t.Fatalf("decrypt detail: %q", detail)
	}
	if detail := failureDetail(errInvalidPayload); detail == "" {
		t.Fatal("missing invalid payload detail")
	}
}
