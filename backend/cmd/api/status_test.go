package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/url"
	"syscall"
	"testing"
	"time"

	"github.com/vibe-k8s-paas/backend/internal/adapters/postgres"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

func node(name string, ready corev1.ConditionStatus) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: ready}}},
	}
}

func TestClusterStatus(t *testing.T) {
	store := newMemoryRegistry()
	api, err := newControlAPI(store, adminToken, bytes.Repeat([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	api.statusEvery = 45 * time.Second
	client := fake.NewSimpleClientset(node("a", corev1.ConditionTrue), node("b", corev1.ConditionFalse))
	api.client = func([]byte) (kubernetes.Interface, error) { return client, nil }
	handler := withHeaders(api.routes())
	var cluster postgres.Cluster
	w := request(t, handler, "POST", "/api/v1/clusters", adminToken, `{"name":"cluster","kubeconfig":"config"}`)
	if w.Code != http.StatusCreated || json.Unmarshal(w.Body.Bytes(), &cluster) != nil {
		t.Fatalf("create cluster: %d %s", w.Code, w.Body)
	}
	path := "/api/v1/clusters/" + cluster.ID + "/status"

	get := func() clusterStatus {
		t.Helper()
		w := request(t, handler, "GET", path, adminToken, "")
		var status clusterStatus
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &status) != nil {
			t.Fatalf("status: %d %s", w.Code, w.Body)
		}
		return status
	}
	if s := get(); s.State != "degraded" || s.Nodes == nil || s.Nodes.Total != 2 || s.Nodes.Ready != 1 || s.RefreshIntervalSeconds != 45 {
		t.Fatalf("degraded status: %+v", s)
	}

	client.PrependReactor("list", "nodes", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, &url.Error{Op: "Get", URL: "https://secret-host", Err: syscall.ECONNREFUSED}
	})
	s := get()
	if s.State != "offline" || s.Nodes != nil || s.Error == "" || bytes.Contains([]byte(s.Error), []byte("secret-host")) {
		t.Fatalf("offline status: %+v", s)
	}

	if w := request(t, handler, "GET", path, "", ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated: %d", w.Code)
	}
	user := newUserToken(t, handler)
	if w := request(t, handler, "GET", path, user, ""); w.Code != http.StatusForbidden {
		t.Fatalf("no permission: %d", w.Code)
	}
}

func TestStatusIntervalFromEnv(t *testing.T) {
	for value, want := range map[string]int{"": 30, "10": 10, "3600": 3600} {
		t.Setenv("CLUSTER_STATUS_REFRESH_SECONDS", value)
		got, err := statusIntervalFromEnv()
		if err != nil || int(got.Seconds()) != want {
			t.Errorf("%q: %v, %v", value, got, err)
		}
	}
	for _, value := range []string{"1", "abc", "3601", "-5"} {
		t.Setenv("CLUSTER_STATUS_REFRESH_SECONDS", value)
		if _, err := statusIntervalFromEnv(); err == nil {
			t.Errorf("%q accepted", value)
		}
	}
}

func newUserToken(t *testing.T, handler http.Handler) string {
	t.Helper()
	w := request(t, handler, "POST", "/api/v1/users", adminToken, `{"name":"reader"}`)
	var user struct {
		Token string `json:"token"`
	}
	if w.Code != http.StatusCreated || json.Unmarshal(w.Body.Bytes(), &user) != nil {
		t.Fatalf("create user: %d %s", w.Code, w.Body)
	}
	return user.Token
}
