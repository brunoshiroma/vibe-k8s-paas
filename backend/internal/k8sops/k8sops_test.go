package k8sops

import (
	"context"
	"errors"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
)

func TestCreateDeployment(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	resource, err := CreateDeployment(ctx, client, DeploymentSpec{Name: "nginx", Namespace: "default", Image: "nginx:stable", Replicas: 1, Port: 80})
	if err != nil {
		t.Fatal(err)
	}
	if resource.Name != "nginx" || resource.Namespace != "default" || resource.Replicas != 1 {
		t.Fatalf("resource: %+v", resource)
	}
	deployment, err := client.AppsV1().Deployments("default").Get(ctx, "nginx", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if *deployment.Spec.Replicas != 1 || deployment.Spec.Template.Spec.Containers[0].Image != "nginx:stable" ||
		deployment.Spec.Template.Spec.Containers[0].Ports[0].ContainerPort != 80 ||
		deployment.Spec.Selector.MatchLabels["app"] != deployment.Spec.Template.Labels["app"] {
		t.Fatalf("deployment: %+v", deployment.Spec)
	}
	if _, err := CreateDeployment(ctx, client, DeploymentSpec{Name: "nginx", Namespace: "default", Image: "nginx:stable", Replicas: 1, Port: 80}); !apierrors.IsAlreadyExists(err) {
		t.Fatalf("duplicate: %v", err)
	}
	if _, err := CreateDeployment(ctx, client, DeploymentSpec{Name: "Invalid", Namespace: "default", Image: "nginx", Replicas: 1, Port: 80}); !errors.Is(err, ErrInvalidDeployment) {
		t.Fatalf("invalid: %v", err)
	}
}

func TestRouteLifecycle(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset(&appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default"},
		Spec:       appsv1.DeploymentSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}}},
	})
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		gatewayClasses: "GatewayClassList", gateways: "GatewayList", httpRoutes: "HTTPRouteList",
	})
	input := RouteInput{Name: "web", Namespace: "default", Hostname: "web.example.com", Deployment: "web", ServicePort: 80, TargetPort: 8080}
	created, err := SaveRoute(ctx, client, dyn, DefaultGateway, input, false)
	if err != nil {
		t.Fatal(err)
	}
	if created.Hostname != "web.example.com" || created.Service == "" || created.Gateway != "envoy-gateway-system/vibe-gateway" {
		t.Fatalf("created: %+v", created)
	}
	svc, err := client.CoreV1().Services("default").Get(ctx, created.Service, metav1.GetOptions{})
	if err != nil || svc.Spec.Selector["app"] != "web" || svc.Spec.Ports[0].TargetPort.IntVal != 8080 {
		t.Fatalf("service: %+v %v", svc, err)
	}
	if _, err := dyn.Resource(gatewayClasses).Get(ctx, DefaultGateway.Class, metav1.GetOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := dyn.Resource(gateways).Namespace(DefaultGateway.Namespace).Get(ctx, DefaultGateway.Name, metav1.GetOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := dyn.Resource(gateways).Namespace("default").Get(ctx, DefaultGateway.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("no per-namespace gateway expected: %v", err)
	}
	route, err := dyn.Resource(httpRoutes).Namespace("default").Get(ctx, "web", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	parents, _, _ := unstructured.NestedSlice(route.Object, "spec", "parentRefs")
	if len(parents) != 1 || parents[0].(map[string]interface{})["name"] != "vibe-gateway" || parents[0].(map[string]interface{})["namespace"] != "envoy-gateway-system" {
		t.Fatalf("parentRefs: %v", parents)
	}
	if _, err := SaveRoute(ctx, client, dyn, DefaultGateway, input, false); !apierrors.IsConflict(err) {
		t.Fatalf("duplicate: %v", err)
	}
	list, err := ListRoutes(ctx, dyn, DefaultGateway, "default")
	if err != nil || len(list) != 1 || list[0].Service != created.Service {
		t.Fatalf("list: %+v %v", list, err)
	}
	updatedInput := input
	updatedInput.Hostname = "new.example.com"
	updatedInput.TargetPort = 9090
	updated, err := SaveRoute(ctx, client, dyn, DefaultGateway, updatedInput, true)
	if err != nil {
		t.Fatal(err)
	}
	if updated.Hostname != "new.example.com" || updated.Service == created.Service {
		t.Fatalf("updated: %+v", updated)
	}
	if _, err := client.CoreV1().Services("default").Get(ctx, created.Service, metav1.GetOptions{}); err != nil {
		t.Fatalf("old service removed: %v", err)
	}
	if err := DeleteRoute(ctx, dyn, "default", "web"); err != nil {
		t.Fatal(err)
	}
	if _, err := dyn.Resource(httpRoutes).Namespace("default").Get(ctx, "web", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("route still exists: %v", err)
	}
	if _, err := client.CoreV1().Services("default").Get(ctx, updated.Service, metav1.GetOptions{}); err != nil {
		t.Fatalf("service removed: %v", err)
	}
	if _, err := dyn.Resource(gateways).Namespace(DefaultGateway.Namespace).Get(ctx, DefaultGateway.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("gateway removed: %v", err)
	}
}

func TestRouteDoesNotOverwriteUnmanagedResources(t *testing.T) {
	ctx := context.Background()
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	obj := routeObject(RouteInput{Name: "other", Namespace: "default", Hostname: "other.example.com", Deployment: "web", ServicePort: 80, TargetPort: 80}, "service", DefaultGateway)
	obj.SetLabels(nil)
	if _, err := dyn.Resource(httpRoutes).Namespace("default").Create(ctx, obj, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := DeleteRoute(ctx, dyn, "default", "other"); !apierrors.IsConflict(err) {
		t.Fatalf("unmanaged delete: %v", err)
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
		"metadata": map[string]interface{}{"name": DefaultGateway.Class},
		"spec":     map[string]interface{}{"controllerName": "other.example/controller"},
	}}
	if _, err := dyn.Resource(gatewayClasses).Create(ctx, class, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := ensureGateway(ctx, dyn, DefaultGateway); !apierrors.IsConflict(err) {
		t.Fatalf("incompatible class should conflict: %v", err)
	}
	if _, err := dyn.Resource(gateways).Namespace(DefaultGateway.Namespace).Get(ctx, DefaultGateway.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("gateway should not have been created: %v", err)
	}
}

func TestEnsureGatewayAcceptsOnlyCompatibleExisting(t *testing.T) {
	ctx := context.Background()
	gateway := func(from string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "gateway.networking.k8s.io/v1", "kind": "Gateway",
			"metadata": map[string]interface{}{"name": DefaultGateway.Name, "namespace": DefaultGateway.Namespace},
			"spec": map[string]interface{}{"gatewayClassName": DefaultGateway.Class, "listeners": []interface{}{map[string]interface{}{
				"name": "http", "protocol": "HTTP", "port": int64(80),
				"allowedRoutes": map[string]interface{}{"namespaces": map[string]interface{}{"from": from}},
			}}},
		}}
	}
	for from, want := range map[string]bool{"All": true, "Same": false} {
		dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
		if err := ensureGatewayClass(ctx, dyn, DefaultGateway.Class); err != nil {
			t.Fatal(err)
		}
		if _, err := dyn.Resource(gateways).Namespace(DefaultGateway.Namespace).Create(ctx, gateway(from), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := ensureGateway(ctx, dyn, DefaultGateway); (err == nil) != want {
			t.Errorf("allowedRoutes %s: err=%v want ok=%v", from, err, want)
		}
	}
}

func TestRouteConditionsComeFromSharedGatewayParent(t *testing.T) {
	obj := routeObject(RouteInput{Name: "web", Namespace: "default", Hostname: "web.example.com", Deployment: "web", ServicePort: 80, TargetPort: 80}, "svc", DefaultGateway)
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
	view, err := routeFromObject(obj, DefaultGateway)
	if err != nil || len(view.Conditions) != 1 || view.Conditions[0].Reason != "Accepted" {
		t.Fatalf("conditions: %+v %v", view.Conditions, err)
	}
}

func TestDescribeErrorSanitizes(t *testing.T) {
	if detail := DescribeError(errors.New("https://secret-host failed")); strings.Contains(detail, "secret-host") {
		t.Fatalf("leaked upstream text: %q", detail)
	}
	if detail := DescribeError(ErrUnsupportedDeployment); detail != ErrUnsupportedDeployment.Error() {
		t.Fatalf("validation detail: %q", detail)
	}
}
