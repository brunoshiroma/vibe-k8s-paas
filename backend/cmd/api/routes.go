package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"reflect"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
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

// gatewayRef identifies the single Gateway shared by every managed HTTPRoute.
type gatewayRef struct{ Name, Namespace, Class string }

func (g gatewayRef) String() string { return g.Namespace + "/" + g.Name }

var defaultGateway = gatewayRef{Name: "vibe-gateway", Namespace: "envoy-gateway-system", Class: "eg"}

func gatewayFromEnv() (gatewayRef, error) {
	g := gatewayRef{Name: env("GATEWAY_NAME", defaultGateway.Name), Namespace: env("GATEWAY_NAMESPACE", defaultGateway.Namespace), Class: env("GATEWAY_CLASS", defaultGateway.Class)}
	if len(utilvalidation.IsDNS1123Subdomain(g.Name)) != 0 || len(utilvalidation.IsDNS1123Subdomain(g.Class)) != 0 || len(validation.ValidateNamespaceName(g.Namespace, false)) != 0 {
		return gatewayRef{}, errors.New("GATEWAY_NAME, GATEWAY_NAMESPACE and GATEWAY_CLASS must be valid Kubernetes names")
	}
	return g, nil
}

type routeInput struct {
	Name        string `json:"name"`
	Namespace   string `json:"namespace"`
	Hostname    string `json:"hostname"`
	Deployment  string `json:"deployment"`
	ServicePort int32  `json:"servicePort"`
	TargetPort  int32  `json:"targetPort"`
}

type routeView struct {
	routeInput
	Service    string             `json:"service"`
	Gateway    string             `json:"gateway"`
	Generation int64              `json:"generation"`
	Conditions []metav1.Condition `json:"conditions"`
	Addresses  []string           `json:"addresses"`
}

func routeValid(v routeInput) bool {
	return len(utilvalidation.IsDNS1035Label(v.Name)) == 0 &&
		len(validation.ValidateNamespaceName(v.Namespace, false)) == 0 &&
		len(utilvalidation.IsDNS1123Subdomain(v.Hostname)) == 0 &&
		len(utilvalidation.IsDNS1123Subdomain(v.Deployment)) == 0 &&
		v.ServicePort > 0 && v.ServicePort <= 65535 && v.TargetPort > 0 && v.TargetPort <= 65535
}

func (a *controlAPI) routeClients(w http.ResponseWriter, r *http.Request) (kubernetes.Interface, dynamic.Interface, bool) {
	config, ok := a.clusterConfig(w, r)
	if !ok {
		return nil, nil, false
	}
	client, err := a.client(config)
	if err != nil {
		a.fail(w, r, err)
		return nil, nil, false
	}
	dyn, err := a.dynamicClient(config)
	if err != nil {
		a.fail(w, r, err)
		return nil, nil, false
	}
	return client, dyn, true
}

func routeError(w http.ResponseWriter, r *http.Request, err error) {
	log.Printf("kubernetes route request failed: correlation_id=%s error_type=%T", correlationID(r), err)
	switch {
	case apierrors.IsAlreadyExists(err), apierrors.IsConflict(err):
		writeProblem(w, r, http.StatusConflict, "Conflict", "A resource already exists or changed; refresh and check the existing resources")
	case apierrors.IsNotFound(err):
		writeProblem(w, r, http.StatusNotFound, "Not found", "Kubernetes resource not found; check the namespace, deployment and Gateway API installation")
	case apierrors.IsInvalid(err), apierrors.IsBadRequest(err):
		writeProblem(w, r, http.StatusBadRequest, "Invalid route", "Kubernetes rejected the configuration")
	default:
		writeProblem(w, r, http.StatusBadGateway, "Kubernetes request failed", kubernetesErrorDetail(err))
	}
}

func conflict(resource, name string) error {
	return apierrors.NewConflict(schema.GroupResource{Resource: resource}, name, errors.New("incompatible resource"))
}

func (a *controlAPI) listRoutes(w http.ResponseWriter, r *http.Request, who identity) {
	if !a.allowed(w, r, who, false) {
		return
	}
	namespace := r.URL.Query().Get("namespace")
	if namespace != "" && len(validation.ValidateNamespaceName(namespace, false)) != 0 {
		writeProblem(w, r, http.StatusBadRequest, "Invalid namespace", "Namespace must be a Kubernetes namespace name")
		return
	}
	_, dyn, ok := a.routeClients(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	list, err := dyn.Resource(httpRoutes).Namespace(namespace).List(ctx, metav1.ListOptions{LabelSelector: managedLabel + "=" + managedValue})
	if err != nil {
		routeError(w, r, err)
		return
	}
	addresses, err := a.gatewayAddresses(ctx, dyn)
	if err != nil {
		routeError(w, r, err)
		return
	}
	items := make([]routeView, 0, len(list.Items))
	for i := range list.Items {
		view, err := routeFromObject(&list.Items[i], a.gateway)
		if err != nil {
			routeError(w, r, err)
			return
		}
		view.Addresses = append(view.Addresses, addresses...)
		items = append(items, view)
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"items": items})
}

// gatewayAddresses returns the shared Gateway addresses, or none while it has not been provisioned.
func (a *controlAPI) gatewayAddresses(ctx context.Context, dyn dynamic.Interface) ([]string, error) {
	gw, err := dyn.Resource(gateways).Namespace(a.gateway.Namespace).Get(ctx, a.gateway.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	items, _, err := unstructured.NestedSlice(gw.Object, "status", "addresses")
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

func routeFromObject(obj *unstructured.Unstructured, gw gatewayRef) (routeView, error) {
	annotations := obj.GetAnnotations()
	servicePort, err := strconv.ParseInt(annotations["vibe-k8s-paas/service-port"], 10, 32)
	if err != nil {
		return routeView{}, err
	}
	targetPort, err := strconv.ParseInt(annotations["vibe-k8s-paas/target-port"], 10, 32)
	if err != nil {
		return routeView{}, err
	}
	hostnames, _, err := unstructured.NestedStringSlice(obj.Object, "spec", "hostnames")
	if err != nil || len(hostnames) != 1 {
		return routeView{}, errors.New("invalid managed route hostnames")
	}
	view := routeView{
		routeInput: routeInput{Name: obj.GetName(), Namespace: obj.GetNamespace(), Hostname: hostnames[0], Deployment: annotations["vibe-k8s-paas/deployment"], ServicePort: int32(servicePort), TargetPort: int32(targetPort)},
		Service:    annotations["vibe-k8s-paas/service"], Gateway: gw.String(),
		Generation: obj.GetGeneration(),
		Conditions: []metav1.Condition{}, Addresses: []string{},
	}
	parents, _, err := unstructured.NestedSlice(obj.Object, "status", "parents")
	if err != nil {
		return routeView{}, err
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
			return routeView{}, err
		}
		for _, raw := range conditions {
			data, err := json.Marshal(raw)
			if err != nil {
				return routeView{}, err
			}
			var condition metav1.Condition
			if err := json.Unmarshal(data, &condition); err != nil {
				return routeView{}, err
			}
			view.Conditions = append(view.Conditions, condition)
		}
	}
	return view, nil
}

func (a *controlAPI) createRoute(w http.ResponseWriter, r *http.Request, who identity) {
	a.saveRoute(w, r, who, false)
}

func (a *controlAPI) updateRoute(w http.ResponseWriter, r *http.Request, who identity) {
	a.saveRoute(w, r, who, true)
}

func (a *controlAPI) saveRoute(w http.ResponseWriter, r *http.Request, who identity, update bool) {
	if !a.allowedRole(w, r, who, "write") {
		return
	}
	var input routeInput
	if !decode(w, r, &input) {
		return
	}
	if update {
		if input.Name != r.PathValue("route") || input.Namespace != r.PathValue("namespace") {
			writeProblem(w, r, http.StatusBadRequest, "Invalid route", "Name and namespace must match the URL")
			return
		}
	}
	if !routeValid(input) {
		writeProblem(w, r, http.StatusBadRequest, "Invalid route", "Use valid Kubernetes names, a DNS hostname and ports from 1 to 65535")
		return
	}
	client, dyn, ok := a.routeClients(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	action := "create"
	if update {
		action = "update"
	}
	if err := a.store.AuditRouteMutation(ctx, who.id, r.PathValue("cluster"), action, input.Namespace, input.Name, correlationID(r)); err != nil {
		a.fail(w, r, err)
		return
	}
	routes := dyn.Resource(httpRoutes).Namespace(input.Namespace)
	var existing *unstructured.Unstructured
	var err error
	if update {
		existing, err = routes.Get(ctx, input.Name, metav1.GetOptions{})
		if err != nil {
			routeError(w, r, err)
			return
		}
		if existing.GetLabels()[managedLabel] != managedValue {
			routeError(w, r, conflict("httproutes", input.Name))
			return
		}
	} else {
		_, err = routes.Get(ctx, input.Name, metav1.GetOptions{})
		if err == nil {
			routeError(w, r, conflict("httproutes", input.Name))
			return
		}
		if !apierrors.IsNotFound(err) {
			routeError(w, r, err)
			return
		}
	}
	deployment, err := client.AppsV1().Deployments(input.Namespace).Get(ctx, input.Deployment, metav1.GetOptions{})
	if err != nil {
		routeError(w, r, err)
		return
	}
	if deployment.Spec.Selector == nil || len(deployment.Spec.Selector.MatchLabels) == 0 || len(deployment.Spec.Selector.MatchExpressions) != 0 {
		writeProblem(w, r, http.StatusBadRequest, "Unsupported deployment", "The deployment must have a non-empty matchLabels selector without matchExpressions")
		return
	}
	selector := deployment.Spec.Selector.MatchLabels
	// Derive a distinct Service when the backend changes, so route updates never
	// change the backend of another in-flight or existing route.
	key, err := json.Marshal(struct {
		Route    routeInput
		Selector map[string]string
	}{routeInput{Name: input.Name, Namespace: input.Namespace, Deployment: input.Deployment, ServicePort: input.ServicePort, TargetPort: input.TargetPort}, selector})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	sum := sha256.Sum256(key)
	serviceName := "vibe-" + hex.EncodeToString(sum[:10])
	if err := ensureGateway(ctx, dyn, a.gateway); err != nil {
		routeError(w, r, err)
		return
	}
	service := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: serviceName, Namespace: input.Namespace, Labels: map[string]string{managedLabel: managedValue}},
		Spec:       corev1.ServiceSpec{Selector: selector, Ports: []corev1.ServicePort{{Name: "http", Port: input.ServicePort, TargetPort: intstr.FromInt32(input.TargetPort), Protocol: corev1.ProtocolTCP}}},
	}
	if err := ensureService(ctx, client, service); err != nil {
		routeError(w, r, err)
		return
	}
	obj := routeObject(input, serviceName, a.gateway)
	if update {
		existing.Object["spec"] = obj.Object["spec"]
		annotations := existing.GetAnnotations()
		if annotations == nil {
			annotations = map[string]string{}
		}
		for key, value := range obj.GetAnnotations() {
			annotations[key] = value
		}
		existing.SetAnnotations(annotations)
		obj, err = routes.Update(ctx, existing, metav1.UpdateOptions{})
	} else {
		obj, err = routes.Create(ctx, obj, metav1.CreateOptions{})
	}
	if err != nil {
		routeError(w, r, err)
		return
	}
	view, err := routeFromObject(obj, a.gateway)
	if err != nil {
		routeError(w, r, err)
		return
	}
	status := http.StatusCreated
	if update {
		status = http.StatusOK
	}
	writeJSON(w, status, view)
}

// ensureGateway creates the shared Gateway (and its GatewayClass) when missing and never
// modifies an existing one. A pre-provisioned Gateway, such as deploy/gateway/gateway.yaml,
// is accepted when it is served by Envoy Gateway and accepts HTTP routes from every namespace.
func ensureGateway(ctx context.Context, dyn dynamic.Interface, ref gatewayRef) error {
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

func routeObject(input routeInput, service string, gw gatewayRef) *unstructured.Unstructured {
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

func (a *controlAPI) deleteRoute(w http.ResponseWriter, r *http.Request, who identity) {
	if !a.allowedRole(w, r, who, "write") {
		return
	}
	namespace, name := r.PathValue("namespace"), r.PathValue("route")
	if len(validation.ValidateNamespaceName(namespace, false)) != 0 || len(utilvalidation.IsDNS1035Label(name)) != 0 {
		writeProblem(w, r, http.StatusBadRequest, "Invalid route", "Invalid namespace or route name")
		return
	}
	_, dyn, ok := a.routeClients(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	if err := a.store.AuditRouteMutation(ctx, who.id, r.PathValue("cluster"), "delete", namespace, name, correlationID(r)); err != nil {
		a.fail(w, r, err)
		return
	}
	routes := dyn.Resource(httpRoutes).Namespace(namespace)
	obj, err := routes.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		routeError(w, r, err)
		return
	}
	if obj.GetLabels()[managedLabel] != managedValue {
		routeError(w, r, conflict("httproutes", name))
		return
	}
	uid, version := obj.GetUID(), obj.GetResourceVersion()
	err = routes.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &version}})
	if err != nil {
		routeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
