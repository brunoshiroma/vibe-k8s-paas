// Package k8sops implements the Kubernetes and Gateway API mutations applied by
// the worker for asynchronous jobs, together with the API view helpers shared
// with the synchronous read endpoints.
package k8sops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilvalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

var (
	gatewayClasses = schema.GroupVersionResource{Group: "gateway.networking.k8s.io", Version: "v1", Resource: "gatewayclasses"}
	gateways       = schema.GroupVersionResource{Group: "gateway.networking.k8s.io", Version: "v1", Resource: "gateways"}
	httpRoutes     = schema.GroupVersionResource{Group: "gateway.networking.k8s.io", Version: "v1", Resource: "httproutes"}
)

const (
	managedLabel = "vibe-k8s-paas/managed"
	managedValue = "http-route"

	envoyController = "gateway.envoyproxy.io/gatewayclass-controller"
)

// Gateway identifies the single Gateway shared by every managed HTTPRoute.
type Gateway struct{ Name, Namespace, Class string }

func (g Gateway) String() string { return g.Namespace + "/" + g.Name }

var DefaultGateway = Gateway{Name: "vibe-gateway", Namespace: "envoy-gateway-system", Class: "eg"}

// GatewayFromEnv reads the Gateway configuration from the process environment.
func GatewayFromEnv() (Gateway, error) {
	g := Gateway{
		Name:      env("GATEWAY_NAME", DefaultGateway.Name),
		Namespace: env("GATEWAY_NAMESPACE", DefaultGateway.Namespace),
		Class:     env("GATEWAY_CLASS", DefaultGateway.Class),
	}
	if len(utilvalidation.IsDNS1123Subdomain(g.Name)) != 0 || len(utilvalidation.IsDNS1123Subdomain(g.Class)) != 0 || len(validation.ValidateNamespaceName(g.Namespace, false)) != 0 {
		return Gateway{}, errors.New("GATEWAY_NAME, GATEWAY_NAMESPACE and GATEWAY_CLASS must be valid Kubernetes names")
	}
	return g, nil
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

// ManagedRoutesSelector selects the HTTPRoutes created by this platform.
func ManagedRoutesSelector() string { return managedLabel + "=" + managedValue }

// RouteInput is the manageable portion of an HTTPRoute.
type RouteInput struct {
	Name        string `json:"name"`
	Namespace   string `json:"namespace"`
	Hostname    string `json:"hostname"`
	Deployment  string `json:"deployment"`
	ServicePort int32  `json:"servicePort"`
	TargetPort  int32  `json:"targetPort"`
}

// RouteView extends RouteInput with the state reported by Kubernetes.
type RouteView struct {
	RouteInput
	Service    string             `json:"service"`
	Gateway    string             `json:"gateway"`
	Generation int64              `json:"generation"`
	Conditions []metav1.Condition `json:"conditions"`
	Addresses  []string           `json:"addresses"`
}

// RouteFromObject converts a managed HTTPRoute into a view.
func RouteFromObject(obj *unstructured.Unstructured, gw Gateway) (RouteView, error) {
	return routeFromObject(obj, gw)
}

func routeFromObject(obj *unstructured.Unstructured, gw Gateway) (RouteView, error) {
	annotations := obj.GetAnnotations()
	servicePort, err := strconv.ParseInt(annotations["vibe-k8s-paas/service-port"], 10, 32)
	if err != nil {
		return RouteView{}, err
	}
	targetPort, err := strconv.ParseInt(annotations["vibe-k8s-paas/target-port"], 10, 32)
	if err != nil {
		return RouteView{}, err
	}
	hostnames, _, err := unstructured.NestedStringSlice(obj.Object, "spec", "hostnames")
	if err != nil || len(hostnames) != 1 {
		return RouteView{}, errors.New("invalid managed route hostnames")
	}
	view := RouteView{
		RouteInput: RouteInput{Name: obj.GetName(), Namespace: obj.GetNamespace(), Hostname: hostnames[0], Deployment: annotations["vibe-k8s-paas/deployment"], ServicePort: int32(servicePort), TargetPort: int32(targetPort)},
		Service:    annotations["vibe-k8s-paas/service"], Gateway: gw.String(),
		Generation: obj.GetGeneration(),
		Conditions: []metav1.Condition{}, Addresses: []string{},
	}
	parents, _, err := unstructured.NestedSlice(obj.Object, "status", "parents")
	if err != nil {
		return RouteView{}, err
	}
	for _, p := range parents {
		parent, ok := p.(map[string]interface{})
		if !ok {
			continue
		}
		ref, _, _ := unstructured.NestedString(parent, "parentRef", "name")
		refNamespace, found, _ := unstructured.NestedString(parent, "parentRef", "namespace")
		if !found {
			refNamespace = obj.GetNamespace()
		}
		if ref != gw.Name || refNamespace != gw.Namespace {
			continue
		}
		conditions, _, err := unstructured.NestedSlice(parent, "conditions")
		if err != nil {
			return RouteView{}, err
		}
		for _, raw := range conditions {
			data, err := json.Marshal(raw)
			if err != nil {
				return RouteView{}, err
			}
			var condition metav1.Condition
			if err := json.Unmarshal(data, &condition); err != nil {
				return RouteView{}, err
			}
			view.Conditions = append(view.Conditions, condition)
		}
	}
	return view, nil
}

// GatewayAddresses returns the shared Gateway addresses, or none while it has
// not been provisioned.
func GatewayAddresses(ctx context.Context, dyn dynamic.Interface, gw Gateway) ([]string, error) {
	obj, err := dyn.Resource(gateways).Namespace(gw.Namespace).Get(ctx, gw.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	items, _, err := unstructured.NestedSlice(obj.Object, "status", "addresses")
	if err != nil {
		return nil, err
	}
	var addresses []string
	for _, item := range items {
		if address, ok := item.(map[string]interface{}); ok {
			if value, ok := address["value"].(string); ok {
				addresses = append(addresses, value)
			}
		}
	}
	return addresses, nil
}

// ensureGateway creates the shared Gateway (and its GatewayClass) when missing
// and never modifies an existing one. A pre-provisioned Gateway is accepted when
// it is served by Envoy Gateway and accepts HTTP routes from every namespace.
func ensureGateway(ctx context.Context, dyn dynamic.Interface, ref Gateway) error {
	gws := dyn.Resource(gateways).Namespace(ref.Namespace)
	existing, err := gws.Get(ctx, ref.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if err := ensureGatewayClass(ctx, dyn, ref.Class); err != nil {
			return err
		}
		existing, err = gws.Create(ctx, &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "gateway.networking.k8s.io/v1", "kind": "Gateway",
			"metadata": map[string]interface{}{"name": ref.Name, "namespace": ref.Namespace, "labels": map[string]interface{}{managedLabel: managedValue}},
			"spec": map[string]interface{}{"gatewayClassName": ref.Class, "listeners": []interface{}{map[string]interface{}{
				"name": "http", "protocol": "HTTP", "port": int64(80),
				"allowedRoutes": map[string]interface{}{"namespaces": map[string]interface{}{"from": "All"}},
			}}},
		}}, metav1.CreateOptions{})
	}
	if err != nil {
		return err
	}
	className, _, err := unstructured.NestedString(existing.Object, "spec", "gatewayClassName")
	if err != nil {
		return err
	}
	if err := ensureGatewayClass(ctx, dyn, className); err != nil {
		return err
	}
	listeners, _, err := unstructured.NestedSlice(existing.Object, "spec", "listeners")
	if err != nil {
		return err
	}
	for _, raw := range listeners {
		listener, ok := raw.(map[string]interface{})
		if !ok || listener["name"] != "http" || listener["protocol"] != "HTTP" || listener["port"] != int64(80) {
			continue
		}
		from, _, _ := unstructured.NestedString(listener, "allowedRoutes", "namespaces", "from")
		if _, hasHostname := listener["hostname"]; !hasHostname && from == "All" {
			return nil
		}
	}
	return conflict("gateways", ref.Name)
}

func ensureGatewayClass(ctx context.Context, dyn dynamic.Interface, name string) error {
	class, err := dyn.Resource(gatewayClasses).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		class, err = dyn.Resource(gatewayClasses).Create(ctx, &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "gateway.networking.k8s.io/v1", "kind": "GatewayClass",
			"metadata": map[string]interface{}{"name": name},
			"spec":     map[string]interface{}{"controllerName": envoyController},
		}}, metav1.CreateOptions{})
	}
	if err != nil {
		return err
	}
	if controller, _, err := unstructured.NestedString(class.Object, "spec", "controllerName"); err != nil {
		return err
	} else if controller != envoyController {
		return conflict("gatewayclasses", name)
	}
	return nil
}

func ensureService(ctx context.Context, client kubernetes.Interface, desired *corev1.Service) error {
	services := client.CoreV1().Services(desired.Namespace)
	existing, err := services.Get(ctx, desired.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = services.Create(ctx, desired, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if existing.Labels[managedLabel] != managedValue || (existing.Spec.Type != "" && existing.Spec.Type != corev1.ServiceTypeClusterIP) || !reflect.DeepEqual(existing.Spec.Selector, desired.Spec.Selector) ||
		len(existing.Spec.Ports) != 1 || existing.Spec.Ports[0].Port != desired.Spec.Ports[0].Port ||
		existing.Spec.Ports[0].TargetPort != desired.Spec.Ports[0].TargetPort || existing.Spec.Ports[0].Protocol != corev1.ProtocolTCP {
		return conflict("services", desired.Name)
	}
	return nil
}

func routeObject(input RouteInput, service string, gw Gateway) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "gateway.networking.k8s.io/v1", "kind": "HTTPRoute",
		"metadata": map[string]interface{}{
			"name": input.Name, "namespace": input.Namespace,
			"labels":      map[string]interface{}{managedLabel: managedValue},
			"annotations": map[string]interface{}{"vibe-k8s-paas/deployment": input.Deployment, "vibe-k8s-paas/service": service, "vibe-k8s-paas/service-port": fmt.Sprint(input.ServicePort), "vibe-k8s-paas/target-port": fmt.Sprint(input.TargetPort)},
		},
		"spec": map[string]interface{}{
			"parentRefs": []interface{}{map[string]interface{}{"name": gw.Name, "namespace": gw.Namespace, "sectionName": "http"}},
			"hostnames":  []interface{}{input.Hostname},
			"rules":      []interface{}{map[string]interface{}{"backendRefs": []interface{}{map[string]interface{}{"name": service, "port": int64(input.ServicePort)}}}},
		},
	}}
}

func conflict(resource, name string) error {
	return apierrors.NewConflict(schema.GroupResource{Resource: resource}, name, errors.New("incompatible resource"))
}

// validateNamespace reports whether value is a valid Kubernetes namespace name.
func validateNamespace(value string) bool {
	return len(validation.ValidateNamespaceName(value, false)) == 0
}

// int32Port reports whether value is a valid TCP port.
func int32Port(value int32) bool { return value > 0 && value <= 65535 }
