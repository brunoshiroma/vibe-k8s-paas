package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/vibe-k8s-paas/backend/internal/adapters/postgres"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
)

func TestRouteLifecycle(t *testing.T) {
	ctx := context.Background()
	store := newMemoryRegistry()
	api, err := newControlAPI(store, adminToken, bytes.Repeat([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	client := fake.NewSimpleClientset(&appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default"},
		Spec:       appsv1.DeploymentSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}},
	})
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		gatewayClasses: "GatewayClassList", gateways: "GatewayList", httpRoutes: "HTTPRouteList",
	})
	api.client = func([]byte) (kubernetes.Interface, error) { return client, nil }
	api.dynamicClient = func([]byte) (dynamic.Interface, error) { return dyn, nil }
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
	store.roles["user:"+cluster.ID] = "write"
	for _, invalid := range []string{
		`{"name":"web","namespace":"default","hostname":"*.example.com","deployment":"web","servicePort":80,"targetPort":80}`,
		`{"name":"web","namespace":"default","hostname":"web.example.com","deployment":"web","servicePort":65536,"targetPort":80}`,
	} {
		if w := request(t, handler, "POST", base+"/routes", userToken, invalid); w.Code != http.StatusBadRequest {
			t.Errorf("invalid: %d %s", w.Code, w.Body)
		}
	}
	store.auditErr = errors.New("unavailable")
	if w := request(t, handler, "POST", base+"/routes", userToken, body); w.Code != http.StatusInternalServerError || len(dyn.Actions()) != 0 {
		t.Fatalf("audit: %d %s", w.Code, w.Body)
	}
	store.auditErr = nil
	w = request(t, handler, "POST", base+"/routes", userToken, body)
	var created routeView
	if w.Code != http.StatusCreated || json.Unmarshal(w.Body.Bytes(), &created) != nil || created.Hostname != "web.example.com" || created.Service == "" {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	svc, err := client.CoreV1().Services("default").Get(ctx, created.Service, metav1.GetOptions{})
	if err != nil || svc.Spec.Selector["app"] != "web" || svc.Spec.Ports[0].TargetPort.IntVal != 8080 {
		t.Fatalf("service: %+v %v", svc, err)
	}
	if _, err := dyn.Resource(gatewayClasses).Get(ctx, defaultGateway.Class, metav1.GetOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := dyn.Resource(gateways).Namespace(defaultGateway.Namespace).Get(ctx, defaultGateway.Name, metav1.GetOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := dyn.Resource(gateways).Namespace("default").Get(ctx, defaultGateway.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("no per-namespace gateway expected: %v", err)
	}
	route, err := dyn.Resource(httpRoutes).Namespace("default").Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	parents, _, _ := unstructured.NestedSlice(route.Object, "spec", "parentRefs")
	if len(parents) != 1 || parents[0].(map[string]interface{})["name"] != "vibe-gateway" || parents[0].(map[string]interface{})["namespace"] != "envoy-gateway-system" || created.Gateway != "envoy-gateway-system/vibe-gateway" {
		t.Fatalf("parentRefs: %v gateway: %s", parents, created.Gateway)
	}
	if w := request(t, handler, "POST", base+"/routes", userToken, body); w.Code != http.StatusConflict {
		t.Fatalf("duplicate: %d %s", w.Code, w.Body)
	}
	w = request(t, handler, "GET", base+"/routes?namespace=default", userToken, "")
	var list struct {
		Items []routeView `json:"items"`
	}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &list) != nil || len(list.Items) != 1 || list.Items[0].Service != created.Service {
		t.Fatalf("list: %d %s", w.Code, w.Body)
	}
	itemPath := base + "/namespaces/default/routes/web"
	updatedBody := strings.ReplaceAll(strings.ReplaceAll(body, "web.example.com", "new.example.com"), `"targetPort":8080`, `"targetPort":9090`)
	w = request(t, handler, "PUT", itemPath, userToken, updatedBody)
	var updated routeView
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &updated) != nil || updated.Hostname != "new.example.com" || updated.Service == created.Service {
		t.Fatalf("update: %d %s", w.Code, w.Body)
	}
	if _, err := client.CoreV1().Services("default").Get(ctx, created.Service, metav1.GetOptions{}); err != nil {
		t.Fatalf("old service removed: %v", err)
	}
	if w := request(t, handler, "DELETE", itemPath, userToken, ""); w.Code != http.StatusNoContent {
		t.Fatalf("delete: %d %s", w.Code, w.Body)
	}
	if _, err := client.CoreV1().Services("default").Get(ctx, updated.Service, metav1.GetOptions{}); err != nil {
		t.Fatalf("service removed: %v", err)
	}
	if _, err := dyn.Resource(gateways).Namespace(defaultGateway.Namespace).Get(ctx, defaultGateway.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("gateway removed: %v", err)
	}
	if len(store.audits) != 4 {
		t.Fatalf("audits: %v", store.audits)
	}
}

func TestRouteDoesNotOverwriteUnmanagedResources(t *testing.T) {
	ctx := context.Background()
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	obj := routeObject(routeInput{Name: "other", Namespace: "default", Hostname: "other.example.com", Deployment: "web", ServicePort: 80, TargetPort: 80}, "service", defaultGateway)
	obj.SetLabels(nil)
	if _, err := dyn.Resource(httpRoutes).Namespace("default").Create(ctx, obj, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	store := newMemoryRegistry()
	api, err := newControlAPI(store, adminToken, bytes.Repeat([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	api.client = func([]byte) (kubernetes.Interface, error) { return fake.NewSimpleClientset(), nil }
	api.dynamicClient = func([]byte) (dynamic.Interface, error) { return dyn, nil }
	handler := withHeaders(api.routes())
	w := request(t, handler, "POST", "/api/v1/clusters", adminToken, `{"name":"cluster","kubeconfig":"config"}`)
	var cluster postgres.Cluster
	if err := json.Unmarshal(w.Body.Bytes(), &cluster); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/clusters/" + cluster.ID + "/namespaces/default/routes/other"
	if w := request(t, handler, "DELETE", path, adminToken, ""); w.Code != http.StatusConflict {
		t.Fatalf("unmanaged delete: %d %s", w.Code, w.Body)
	}
	if _, err := dyn.Resource(httpRoutes).Namespace("default").Get(ctx, "other", metav1.GetOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestEnsureServiceDoesNotAdoptOrChangeExistingService(t *testing.T) {
	ctx := context.Background()
	desired := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "vibe-test", Namespace: "default", Labels: map[string]string{managedLabel: managedValue}},
		Spec:       corev1.ServiceSpec{Selector: map[string]string{"app": "web"}, Ports: []corev1.ServicePort{{Port: 80, TargetPort: intstr.FromInt32(8080), Protocol: corev1.ProtocolTCP}}},
	}
	existing := desired.DeepCopy()
	existing.Labels = nil
	client := fake.NewSimpleClientset(existing)
	if err := ensureService(ctx, client, desired); !apierrors.IsConflict(err) {
		t.Fatalf("unmanaged service should conflict: %v", err)
	}
	stored, err := client.CoreV1().Services("default").Get(ctx, desired.Name, metav1.GetOptions{})
	if err != nil || len(stored.Labels) != 0 {
		t.Fatalf("existing service was changed: %+v %v", stored, err)
	}
	existing = desired.DeepCopy()
	existing.Spec.Ports[0].TargetPort = intstr.FromInt32(9090)
	client = fake.NewSimpleClientset(existing)
	if err := ensureService(ctx, client, desired); !apierrors.IsConflict(err) {
		t.Fatalf("different backend should conflict: %v", err)
	}
}

func TestGatewayClassConflict(t *testing.T) {
	ctx := context.Background()
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	class := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "gateway.networking.k8s.io/v1", "kind": "GatewayClass",
		"metadata": map[string]interface{}{"name": defaultGateway.Class},
		"spec":     map[string]interface{}{"controllerName": "other.example/controller"},
	}}
	if _, err := dyn.Resource(gatewayClasses).Create(ctx, class, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := ensureGateway(ctx, dyn, defaultGateway); !apierrors.IsConflict(err) {
		t.Fatalf("incompatible class should conflict: %v", err)
	}
	if _, err := dyn.Resource(gateways).Namespace(defaultGateway.Namespace).Get(ctx, defaultGateway.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("gateway should not have been created: %v", err)
	}
}

func TestEnsureGatewayAcceptsOnlyCompatibleExisting(t *testing.T) {
	ctx := context.Background()
	gateway := func(from string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "gateway.networking.k8s.io/v1", "kind": "Gateway",
			"metadata": map[string]interface{}{"name": defaultGateway.Name, "namespace": defaultGateway.Namespace},
			"spec": map[string]interface{}{"gatewayClassName": defaultGateway.Class, "listeners": []interface{}{map[string]interface{}{
				"name": "http", "protocol": "HTTP", "port": int64(80),
				"allowedRoutes": map[string]interface{}{"namespaces": map[string]interface{}{"from": from}},
			}}},
		}}
	}
	for from, want := range map[string]bool{"All": true, "Same": false} {
		dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
		if err := ensureGatewayClass(ctx, dyn, defaultGateway.Class); err != nil {
			t.Fatal(err)
		}
		if _, err := dyn.Resource(gateways).Namespace(defaultGateway.Namespace).Create(ctx, gateway(from), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := ensureGateway(ctx, dyn, defaultGateway); (err == nil) != want {
			t.Errorf("allowedRoutes %s: err=%v want ok=%v", from, err, want)
		}
	}
}

func TestRouteConditionsComeFromSharedGatewayParent(t *testing.T) {
	obj := routeObject(routeInput{Name: "web", Namespace: "default", Hostname: "web.example.com", Deployment: "web", ServicePort: 80, TargetPort: 80}, "svc", defaultGateway)
	parent := func(name, namespace, reason string) interface{} {
		return map[string]interface{}{
			"parentRef":  map[string]interface{}{"name": name, "namespace": namespace},
			"conditions": []interface{}{map[string]interface{}{"type": "Accepted", "status": "True", "reason": reason}},
		}
	}
	obj.Object["status"] = map[string]interface{}{"parents": []interface{}{
		parent("vibe-gateway", "other", "WrongNamespace"),
		parent("vibe-gateway", "envoy-gateway-system", "Accepted"),
	}}
	view, err := routeFromObject(obj, defaultGateway)
	if err != nil || len(view.Conditions) != 1 || view.Conditions[0].Reason != "Accepted" {
		t.Fatalf("conditions: %+v %v", view.Conditions, err)
	}
}
