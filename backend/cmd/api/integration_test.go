package main

import (
	"bytes"
	"context"
	"crypto/x509"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/vibe-k8s-paas/backend/internal/adapters/postgres"
)

func TestPostgresAndKubernetesIntegration(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to an isolated test database")
	}
	ctx := context.Background()
	store, err := postgres.OpenRegistry(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	api, err := newControlAPI(store, adminToken, bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	handler := withHeaders(api.routes())

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer kube-test-token" {
			t.Errorf("missing Kubernetes credentials")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/namespaces":
			if r.URL.Query().Get("limit") != "500" {
				t.Error("namespace pagination limit not sent")
			}
			if r.URL.Query().Get("continue") == "" {
				fmt.Fprint(w, `{"apiVersion":"v1","kind":"NamespaceList","metadata":{"continue":"next"},"items":[{"metadata":{"name":"team"}}]}`)
			} else if r.URL.Query().Get("continue") == "next" {
				fmt.Fprint(w, `{"apiVersion":"v1","kind":"NamespaceList","items":[{"metadata":{"name":"empty"}}]}`)
			} else {
				http.Error(w, "unexpected continuation", http.StatusBadRequest)
			}
		case "/api/v1/namespaces/team/services":
			fmt.Fprint(w, `{"apiVersion":"v1","kind":"ServiceList","items":[{"metadata":{"name":"svc","namespace":"team"},"spec":{"type":"ClusterIP","clusterIP":"10.0.0.1"}}]}`)
		case "/apis/apps/v1/namespaces/team/deployments":
			fmt.Fprint(w, `{"apiVersion":"apps/v1","kind":"DeploymentList","items":[{"metadata":{"name":"app","namespace":"team"},"spec":{"replicas":2},"status":{"readyReplicas":1}}]}`)
		case "/api/v1/namespaces/team/pods":
			if r.URL.Query().Get("limit") != "500" {
				t.Error("pagination limit not sent")
			}
			if r.URL.Query().Get("continue") == "" {
				fmt.Fprint(w, `{"apiVersion":"v1","kind":"PodList","metadata":{"continue":"next"},"items":[{"metadata":{"name":"pod","namespace":"team"},"status":{"phase":"Running"}}]}`)
			} else if r.URL.Query().Get("continue") == "next" {
				fmt.Fprint(w, `{"apiVersion":"v1","kind":"PodList","items":[{"metadata":{"name":"pod-2","namespace":"team"}}]}`)
			} else {
				http.Error(w, "unexpected continuation", http.StatusBadRequest)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	cert, err := x509.ParseCertificate(server.TLS.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	ca := base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}))
	config := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: cluster
  cluster:
    server: %s
    certificate-authority-data: %s
users:
- name: user
  user:
    token: kube-test-token
contexts:
- name: context
  context:
    cluster: cluster
    user: user
current-context: context
`, server.URL, ca)
	suffix, err := randomHex(8)
	if err != nil {
		t.Fatal(err)
	}
	correlation := "integration-" + suffix
	call := func(method, path, token string, body any) *httptest.ResponseRecorder {
		t.Helper()
		var payload []byte
		if body != nil {
			var err error
			payload, err = json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
		}
		r := httptest.NewRequest(method, path, bytes.NewReader(payload))
		r.Header.Set("X-Correlation-ID", correlation)
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	var cluster struct {
		ID string `json:"id"`
	}
	var user struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	}
	t.Cleanup(func() {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Error(err)
			return
		}
		defer db.Close()
		if cluster.ID != "" {
			if _, err := db.ExecContext(ctx, `DELETE FROM vibe_clusters WHERE id=$1`, cluster.ID); err != nil {
				t.Error(err)
			}
		}
		if user.ID != "" {
			if _, err := db.ExecContext(ctx, `DELETE FROM vibe_users WHERE id=$1`, user.ID); err != nil {
				t.Error(err)
			}
		}
		if _, err := db.ExecContext(ctx, `DELETE FROM vibe_audit WHERE correlation_id=$1`, correlation); err != nil {
			t.Error(err)
		}
	})
	w := call("POST", "/api/v1/clusters", adminToken, map[string]string{"name": "integration-" + suffix, "kubeconfig": config})
	if w.Code != http.StatusCreated {
		t.Fatalf("cluster: %d %s", w.Code, w.Body)
	}
	if err := json.Unmarshal(w.Body.Bytes(), &cluster); err != nil {
		t.Fatal(err)
	}
	stored, err := store.Kubeconfig(ctx, cluster.ID)
	if err != nil || bytes.Contains(stored, []byte("kube-test-token")) {
		t.Fatalf("kubeconfig not encrypted: %v", err)
	}
	w = call("POST", "/api/v1/users", adminToken, map[string]string{"name": "integration-" + suffix})
	if w.Code != http.StatusCreated {
		t.Fatalf("user: %d %s", w.Code, w.Body)
	}
	if err := json.Unmarshal(w.Body.Bytes(), &user); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/clusters/" + cluster.ID
	w = call("PUT", path+"/permissions/"+user.ID, adminToken, map[string]string{"role": "read"})
	if w.Code != http.StatusNoContent {
		t.Fatalf("grant: %d %s", w.Code, w.Body)
	}
	w = call("GET", path+"/namespaces", user.Token, nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"empty"`) {
		t.Fatalf("namespaces: %d %s", w.Code, w.Body)
	}
	w = call("PUT", path+"/kubeconfig", adminToken, map[string]string{"kubeconfig": config})
	if w.Code != http.StatusNoContent {
		t.Fatalf("update kubeconfig: %d %s", w.Code, w.Body)
	}
	updated, err := store.Kubeconfig(ctx, cluster.ID)
	if err != nil || bytes.Equal(updated, stored) || bytes.Contains(updated, []byte("kube-test-token")) {
		t.Fatalf("updated kubeconfig not encrypted: %v", err)
	}
	stored = updated
	w = call("GET", "/api/v1/clusters", user.Token, nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), cluster.ID) {
		t.Fatalf("clusters: %d %s", w.Code, w.Body)
	}
	for _, kind := range []string{"services", "deployments", "pods"} {
		w = call("GET", path+"/"+kind+"?namespace=team", user.Token, nil)
		if w.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", kind, w.Code, w.Body)
		}
		var result struct {
			Items []resource `json:"items"`
		}
		expected := 1
		if kind == "pods" {
			expected = 2
		}
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || len(result.Items) != expected {
			t.Fatalf("%s result: %v %s", kind, err, w.Body)
		}
	}
	w = call("DELETE", path+"/permissions/"+user.ID, adminToken, nil)
	if w.Code != http.StatusNoContent {
		t.Fatalf("revoke: %d", w.Code)
	}
	w = call("GET", path+"/pods?namespace=team", user.Token, nil)
	if w.Code != http.StatusForbidden {
		t.Fatalf("revoked: %d", w.Code)
	}

	reopened, err := postgres.OpenRegistry(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	storedAgain, err := reopened.Kubeconfig(ctx, cluster.ID)
	if err != nil || !bytes.Equal(stored, storedAgain) {
		t.Fatal("cluster was not persisted")
	}
}
