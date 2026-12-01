package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/vibe-k8s-paas/backend/internal/adapters/postgres"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

const adminToken = "0123456789abcdef0123456789abcdef"

type memoryRegistry struct {
	users    map[string][]byte
	clusters map[string][]byte
	roles    map[string]string
	audits   []string
	auditErr error
}

func TestKubernetesErrorDetail(t *testing.T) {
	tests := []struct {
		err  error
		want string
	}{
		{apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("private reason")), "RBAC"},
		{apierrors.NewUnauthorized("private reason"), "credentials"},
		{&url.Error{Op: "Get", URL: "https://private-host", Err: x509.UnknownAuthorityError{}}, "TLS certificate"},
		{context.DeadlineExceeded, "timed out"},
	}
	for _, test := range tests {
		detail := kubernetesErrorDetail(test.err)
		if !strings.Contains(detail, test.want) || strings.Contains(detail, "private") {
			t.Errorf("detail %q, want %q without sensitive data", detail, test.want)
		}
	}
}

func newMemoryRegistry() *memoryRegistry {
	return &memoryRegistry{users: map[string][]byte{}, clusters: map[string][]byte{}, roles: map[string]string{}}
}
func (s *memoryRegistry) UserByToken(_ context.Context, hash []byte) (string, error) {
	for id, value := range s.users {
		if bytes.Equal(hash, value) {
			return id, nil
		}
	}
	return "", postgres.ErrNotFound
}
func (s *memoryRegistry) CreateUser(_ context.Context, id, _ string, hash []byte, _, _ string) error {
	s.users[id] = hash
	return nil
}
func (s *memoryRegistry) DeleteUser(_ context.Context, id, _, _ string) error {
	delete(s.users, id)
	return nil
}
func (s *memoryRegistry) CreateCluster(_ context.Context, id, _ string, config []byte, _, _ string) error {
	s.clusters[id] = config
	return nil
}
func (s *memoryRegistry) UpdateKubeconfig(_ context.Context, id string, config []byte, _, _ string) error {
	if _, ok := s.clusters[id]; !ok {
		return postgres.ErrNotFound
	}
	s.clusters[id] = config
	return nil
}
func (s *memoryRegistry) DeleteCluster(_ context.Context, id, _, _ string) error {
	delete(s.clusters, id)
	return nil
}
func (s *memoryRegistry) Clusters(_ context.Context, user string, global bool) ([]postgres.Cluster, error) {
	result := []postgres.Cluster{}
	for id := range s.clusters {
		if global || s.roles[user+":"+id] != "" {
			result = append(result, postgres.Cluster{ID: id, Name: id})
		}
	}
	return result, nil
}
func (s *memoryRegistry) Kubeconfig(_ context.Context, id string) ([]byte, error) {
	value, ok := s.clusters[id]
	if !ok {
		return nil, postgres.ErrNotFound
	}
	return value, nil
}
func (s *memoryRegistry) Role(_ context.Context, user, cluster string) (string, error) {
	role := s.roles[user+":"+cluster]
	if role == "" {
		return "", postgres.ErrNotFound
	}
	return role, nil
}
func (s *memoryRegistry) Grant(_ context.Context, cluster, user, role, _, _ string) error {
	s.roles[user+":"+cluster] = role
	return nil
}
func (s *memoryRegistry) Revoke(_ context.Context, cluster, user, _, _ string) error {
	delete(s.roles, user+":"+cluster)
	return nil
}
func (s *memoryRegistry) AuditDeploymentCreate(_ context.Context, actor, cluster, namespace, name, correlation string) error {
	if s.auditErr != nil {
		return s.auditErr
	}
	s.audits = append(s.audits, actor+":"+cluster+":"+namespace+"/"+name+":"+correlation)
	return nil
}
func (s *memoryRegistry) AuditRouteMutation(_ context.Context, actor, cluster, action, namespace, name, correlation string) error {
	if s.auditErr != nil {
		return s.auditErr
	}
	s.audits = append(s.audits, actor+":"+cluster+":"+action+":"+namespace+"/"+name+":"+correlation)
	return nil
}

func request(t *testing.T, handler http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	return w
}

func TestCreateDeployment(t *testing.T) {
	store := newMemoryRegistry()
	api, err := newControlAPI(store, adminToken, bytes.Repeat([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	client := fake.NewSimpleClientset()
	api.client = func([]byte) (kubernetes.Interface, error) { return client, nil }
	handler := withHeaders(api.routes())
	w := request(t, handler, "POST", "/api/v1/clusters", adminToken, `{"name":"cluster","kubeconfig":"config"}`)
	var cluster postgres.Cluster
	if w.Code != http.StatusCreated || json.Unmarshal(w.Body.Bytes(), &cluster) != nil {
		t.Fatalf("create cluster: %d %s", w.Code, w.Body)
	}
	userToken := "writer-token"
	hash := sha256.Sum256([]byte(userToken))
	store.users["user"] = hash[:]
	path := "/api/v1/clusters/" + cluster.ID + "/deployments"
	store.roles["user:"+cluster.ID] = "read"
	if w := request(t, handler, "POST", path, userToken, `{}`); w.Code != http.StatusForbidden {
		t.Fatalf("reader: %d %s", w.Code, w.Body)
	}
	if len(client.Actions()) != 0 || len(store.audits) != 0 {
		t.Fatal("reader attempted creation")
	}
	store.roles["user:"+cluster.ID] = "write"
	for _, body := range []string{
		`{"name":"Invalid"}`, `{"namespace":""}`, `{"image":"bad image"}`,
		`{"replicas":-1}`, `{"port":0}`, `{"port":65536}`, `{"unknown":1}`,
	} {
		if w := request(t, handler, "POST", path, userToken, body); w.Code != http.StatusBadRequest {
			t.Errorf("invalid %s: %d %s", body, w.Code, w.Body)
		}
	}
	store.auditErr = errors.New("audit unavailable")
	if w := request(t, handler, "POST", path, userToken, `{}`); w.Code != http.StatusInternalServerError || len(client.Actions()) != 0 {
		t.Fatalf("audit failure: %d %s, actions=%v", w.Code, w.Body, client.Actions())
	}
	store.auditErr = nil
	w = request(t, handler, "POST", path, userToken, `{}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("default create: %d %s", w.Code, w.Body)
	}
	deployment, err := client.AppsV1().Deployments("default").Get(context.Background(), "nginx", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if *deployment.Spec.Replicas != 1 || deployment.Spec.Template.Spec.Containers[0].Image != "nginx:stable" ||
		deployment.Spec.Template.Spec.Containers[0].Ports[0].ContainerPort != 80 ||
		deployment.Spec.Selector.MatchLabels["app"] != deployment.Spec.Template.Labels["app"] || len(store.audits) != 1 {
		t.Fatalf("unexpected defaults: %+v audits=%v", deployment.Spec, store.audits)
	}
	if w := request(t, handler, "POST", path, userToken, `{}`); w.Code != http.StatusConflict {
		t.Fatalf("duplicate: %d %s", w.Code, w.Body)
	}
	store.roles["user:"+cluster.ID] = "admin"
	w = request(t, handler, "POST", path, userToken, `{"name":"web","namespace":"team","image":"example/web:v1","replicas":0,"port":8080}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("custom create: %d %s", w.Code, w.Body)
	}
	deployment, err = client.AppsV1().Deployments("team").Get(context.Background(), "web", metav1.GetOptions{})
	if err != nil || *deployment.Spec.Replicas != 0 || deployment.Spec.Template.Spec.Containers[0].Image != "example/web:v1" || deployment.Spec.Template.Spec.Containers[0].Ports[0].ContainerPort != 8080 {
		t.Fatalf("custom deployment: %+v, %v", deployment, err)
	}
	client.PrependReactor("create", "deployments", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("sensitive upstream message")
	})
	if w := request(t, handler, "POST", path, adminToken, `{"name":"other"}`); w.Code != http.StatusBadGateway || strings.Contains(w.Body.String(), "sensitive upstream message") {
		t.Fatalf("upstream failure: %d %s", w.Code, w.Body)
	}
}

func TestClusterAccessAndResourceLists(t *testing.T) {
	store := newMemoryRegistry()
	api, err := newControlAPI(store, adminToken, bytes.Repeat([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	replicas := int32(2)
	client := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "other"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "empty"}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod-a", Namespace: "team"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod-b", Namespace: "other"}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "team"}, Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP, ClusterIP: "10.0.0.2"}},
		&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: "team"}, Spec: appsv1.DeploymentSpec{Replicas: &replicas}, Status: appsv1.DeploymentStatus{ReadyReplicas: 1}},
	)
	api.client = func(config []byte) (kubernetes.Interface, error) {
		if string(config) != "private-config" {
			return nil, errors.New("unexpected config")
		}
		return client, nil
	}
	handler := withHeaders(api.routes())
	if w := request(t, handler, "GET", "/api/v1/clusters", "", ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous status %d", w.Code)
	}
	w := request(t, handler, "POST", "/api/v1/clusters", adminToken, `{"name":"cluster","kubeconfig":"private-config"}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("create cluster: %d %s", w.Code, w.Body)
	}
	var cluster postgres.Cluster
	if err := json.Unmarshal(w.Body.Bytes(), &cluster); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(store.clusters[cluster.ID], []byte("private-config")) || strings.Contains(w.Body.String(), "private-config") {
		t.Fatal("kubeconfig leaked")
	}

	w = request(t, handler, "POST", "/api/v1/users", adminToken, `{"name":"reader"}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("create user: %d %s", w.Code, w.Body)
	}
	var user struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &user); err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256([]byte(user.Token))
	if !bytes.Equal(store.users[user.ID], hash[:]) || strings.Contains(string(store.users[user.ID]), user.Token) {
		t.Fatal("token not hashed")
	}
	path := "/api/v1/clusters/" + cluster.ID
	if w := request(t, handler, "GET", path+"/pods", user.Token, ""); w.Code != http.StatusForbidden {
		t.Fatalf("unauthorized cluster: %d", w.Code)
	}
	if w := request(t, handler, "GET", "/api/v1/clusters", user.Token, ""); strings.Contains(w.Body.String(), cluster.ID) {
		t.Fatal("cluster leaked")
	}
	if w := request(t, handler, "PUT", path+"/permissions/"+user.ID, adminToken, `{"role":"read"}`); w.Code != http.StatusNoContent {
		t.Fatalf("grant: %d %s", w.Code, w.Body)
	}
	w = request(t, handler, "GET", path+"/namespaces", user.Token, "")
	if w.Code != http.StatusOK {
		t.Fatalf("namespaces: %d %s", w.Code, w.Body)
	}
	var namespaceResult struct {
		Items []string `json:"items"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &namespaceResult); err != nil {
		t.Fatal(err)
	}
	if len(namespaceResult.Items) != 3 || !slices.Contains(namespaceResult.Items, "empty") {
		t.Fatalf("namespace result: %+v", namespaceResult.Items)
	}
	if w := request(t, handler, "PUT", path+"/permissions/"+user.ID, user.Token, `{"role":"admin"}`); w.Code != http.StatusForbidden {
		t.Fatalf("reader granted role: %d", w.Code)
	}

	oldConfig := append([]byte(nil), store.clusters[cluster.ID]...)
	if w := request(t, handler, "PUT", path+"/kubeconfig", user.Token, `{"kubeconfig":"private-config"}`); w.Code != http.StatusForbidden {
		t.Fatalf("reader updated kubeconfig: %d", w.Code)
	}
	if w := request(t, handler, "PUT", path+"/kubeconfig", adminToken, `{"kubeconfig":"invalid"}`); w.Code != http.StatusBadRequest {
		t.Fatalf("invalid kubeconfig: %d", w.Code)
	}
	if !bytes.Equal(oldConfig, store.clusters[cluster.ID]) {
		t.Fatal("invalid update changed kubeconfig")
	}
	if w := request(t, handler, "PUT", "/api/v1/clusters/missing/kubeconfig", adminToken, `{"kubeconfig":"private-config"}`); w.Code != http.StatusNotFound {
		t.Fatalf("missing cluster: %d", w.Code)
	}
	if w := request(t, handler, "PUT", path+"/kubeconfig", adminToken, `{"kubeconfig":"private-config"}`); w.Code != http.StatusNoContent {
		t.Fatalf("update kubeconfig: %d %s", w.Code, w.Body)
	}
	if bytes.Equal(oldConfig, store.clusters[cluster.ID]) || bytes.Contains(store.clusters[cluster.ID], []byte("private-config")) {
		t.Fatal("updated kubeconfig was not freshly encrypted")
	}

	for _, kind := range []string{"services", "deployments", "pods"} {
		w := request(t, handler, "GET", path+"/"+kind+"?namespace=team", user.Token, "")
		if w.Code != http.StatusOK {
			t.Fatalf("%s status %d %s", kind, w.Code, w.Body)
		}
		var result struct {
			Items []resource `json:"items"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if len(result.Items) != 1 || result.Items[0].Namespace != "team" {
			t.Fatalf("%s result: %+v", kind, result.Items)
		}
		if kind == "deployments" && (result.Items[0].Ready != 1 || result.Items[0].Replicas != 2) {
			t.Fatalf("deployment counts: %+v", result.Items[0])
		}
	}
	if w := request(t, handler, "GET", path+"/pods?namespace=Invalid!", user.Token, ""); w.Code != http.StatusBadRequest {
		t.Fatalf("invalid namespace: %d", w.Code)
	}
	client.PrependReactor("list", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("sensitive upstream message")
	})
	if w := request(t, handler, "GET", path+"/pods", user.Token, ""); w.Code != http.StatusBadGateway || strings.Contains(w.Body.String(), "sensitive upstream message") {
		t.Fatalf("upstream failure: %d %s", w.Code, w.Body)
	}
	client.PrependReactor("list", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, &url.Error{Op: "Get", URL: "https://secret-host", Err: syscall.ECONNREFUSED}
	})
	if w := request(t, handler, "GET", path+"/pods", user.Token, ""); w.Code != http.StatusBadGateway || !strings.Contains(w.Body.String(), "connection refused") || strings.Contains(w.Body.String(), "secret-host") {
		t.Fatalf("connection failure: %d %s", w.Code, w.Body)
	}
	store.clusters[cluster.ID][len(store.clusters[cluster.ID])-1] ^= 1
	if w := request(t, handler, "GET", path+"/pods", user.Token, ""); w.Code != http.StatusInternalServerError {
		t.Fatalf("tampered ciphertext: %d", w.Code)
	}
	if w := request(t, handler, "DELETE", path+"/permissions/"+user.ID, adminToken, ""); w.Code != http.StatusNoContent {
		t.Fatalf("revoke: %d", w.Code)
	}
	if w := request(t, handler, "GET", path+"/pods", user.Token, ""); w.Code != http.StatusForbidden {
		t.Fatalf("revoked access: %d", w.Code)
	}
}
