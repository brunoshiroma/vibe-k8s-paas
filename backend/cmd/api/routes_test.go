package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/vibe-k8s-paas/backend/internal/adapters/postgres"
	"github.com/vibe-k8s-paas/backend/internal/domain"
	"github.com/vibe-k8s-paas/backend/internal/jobs"
	"github.com/vibe-k8s-paas/backend/internal/k8sops"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
)

func TestRouteMutationsAreQueued(t *testing.T) {
	store := newMemoryRegistry()
	api, queue := newTestAPI(t, store)
	api.client = func([]byte) (kubernetes.Interface, error) { return fake.NewSimpleClientset(), nil }
	handler := withHeaders(api.routes())
	w := request(t, handler, "POST", "/api/v1/clusters", adminToken, `{"name":"cluster","kubeconfig":"config"}`)
	var cluster postgres.Cluster
	if w.Code != http.StatusCreated || json.Unmarshal(w.Body.Bytes(), &cluster) != nil {
		t.Fatalf("cluster: %d %s", w.Code, w.Body)
	}
	userToken := "writer-token"
	hash := sha256.Sum256([]byte(userToken))
	store.users["user"] = hash[:]
	base := "/api/v1/clusters/" + cluster.ID
	body := `{"name":"web","namespace":"default","hostname":"web.example.com","deployment":"web","servicePort":80,"targetPort":8080}`
	store.roles["user:"+cluster.ID] = "read"
	if w := request(t, handler, "POST", base+"/routes", userToken, body); w.Code != http.StatusForbidden {
		t.Fatalf("reader create: %d %s", w.Code, w.Body)
	}
	if len(queue.published) != 0 {
		t.Fatal("reader enqueued a job")
	}
	store.roles["user:"+cluster.ID] = "write"
	for _, invalid := range []string{
		`{"name":"web","namespace":"default","hostname":"*.example.com","deployment":"web","servicePort":80,"targetPort":80}`,
		`{"name":"web","namespace":"default","hostname":"web.example.com","deployment":"web","servicePort":65536,"targetPort":80}`,
		`{"name":"web","namespace":"default","hostname":"web.example.com","deployment":"web","servicePort":80,"targetPort":80,"unknown":1}`,
	} {
		if w := request(t, handler, "POST", base+"/routes", userToken, invalid); w.Code != http.StatusBadRequest {
			t.Errorf("invalid: %d %s", w.Code, w.Body)
		}
	}
	store.jobErr = errors.New("registry unavailable")
	if w := request(t, handler, "POST", base+"/routes", userToken, body); w.Code != http.StatusInternalServerError {
		t.Fatalf("registry: %d %s", w.Code, w.Body)
	}
	store.jobErr = nil

	w = request(t, handler, "POST", base+"/routes", userToken, body)
	var created domain.Job
	if w.Code != http.StatusAccepted || json.Unmarshal(w.Body.Bytes(), &created) != nil {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	if created.Type != jobs.TypeRouteCreate || created.Status != domain.JobQueued {
		t.Fatalf("create job: %+v", created)
	}
	if location := w.Header().Get("Location"); location != "/api/v1/jobs/"+created.ID {
		t.Fatalf("location: %q", location)
	}
	var createSpec k8sops.RouteInput
	if err := json.Unmarshal(queue.published[0].Payload, &createSpec); err != nil {
		t.Fatal(err)
	}
	if createSpec != (k8sops.RouteInput{Name: "web", Namespace: "default", Hostname: "web.example.com", Deployment: "web", ServicePort: 80, TargetPort: 8080}) {
		t.Fatalf("create payload: %+v", createSpec)
	}

	itemPath := base + "/namespaces/default/routes/web"
	mismatched := `{"name":"other","namespace":"default","hostname":"web.example.com","deployment":"web","servicePort":80,"targetPort":8080}`
	if w := request(t, handler, "PUT", itemPath, userToken, mismatched); w.Code != http.StatusBadRequest {
		t.Fatalf("mismatched update: %d %s", w.Code, w.Body)
	}
	w = request(t, handler, "PUT", itemPath, userToken, `{"name":"web","namespace":"default","hostname":"new.example.com","deployment":"web","servicePort":80,"targetPort":9090}`)
	var updated domain.Job
	if w.Code != http.StatusAccepted || json.Unmarshal(w.Body.Bytes(), &updated) != nil {
		t.Fatalf("update: %d %s", w.Code, w.Body)
	}
	if updated.Type != jobs.TypeRouteUpdate {
		t.Fatalf("update job: %+v", updated)
	}
	var updateSpec k8sops.RouteInput
	if err := json.Unmarshal(queue.published[1].Payload, &updateSpec); err != nil {
		t.Fatal(err)
	}
	if updateSpec.Hostname != "new.example.com" || updateSpec.TargetPort != 9090 {
		t.Fatalf("update payload: %+v", updateSpec)
	}

	if w := request(t, handler, "DELETE", base+"/namespaces/default/routes/Invalid", userToken, ""); w.Code != http.StatusBadRequest {
		t.Fatalf("invalid delete: %d %s", w.Code, w.Body)
	}
	w = request(t, handler, "DELETE", itemPath, userToken, "")
	var deleted domain.Job
	if w.Code != http.StatusAccepted || json.Unmarshal(w.Body.Bytes(), &deleted) != nil {
		t.Fatalf("delete: %d %s", w.Code, w.Body)
	}
	if deleted.Type != jobs.TypeRouteDelete {
		t.Fatalf("delete job: %+v", deleted)
	}
	var deleteSpec jobs.RouteDelete
	if err := json.Unmarshal(queue.published[2].Payload, &deleteSpec); err != nil {
		t.Fatal(err)
	}
	if deleteSpec != (jobs.RouteDelete{Name: "web", Namespace: "default"}) {
		t.Fatalf("delete payload: %+v", deleteSpec)
	}

	if w := request(t, handler, "GET", "/api/v1/jobs/"+deleted.ID, userToken, ""); w.Code != http.StatusOK {
		t.Fatalf("job status: %d %s", w.Code, w.Body)
	}
	if len(queue.published) != 3 {
		t.Fatalf("published: %d", len(queue.published))
	}
	if !bytes.Contains([]byte(store.audits[0]), []byte("job.create")) {
		t.Fatalf("audits: %v", store.audits)
	}
}
