package k8sops

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilvalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

var (
	// ErrInvalidRoute reports a locally rejected route specification.
	ErrInvalidRoute = errors.New("use valid Kubernetes names, a DNS hostname and ports from 1 to 65535")
	// ErrUnsupportedDeployment reports a Deployment without a plain matchLabels selector.
	ErrUnsupportedDeployment = errors.New("the deployment must have a non-empty matchLabels selector without matchExpressions")
)

// Validate checks the route fields before they reach Kubernetes.
func (v RouteInput) Validate() error {
	if len(utilvalidation.IsDNS1035Label(v.Name)) != 0 ||
		!validateNamespace(v.Namespace) ||
		len(utilvalidation.IsDNS1123Subdomain(v.Hostname)) != 0 ||
		len(utilvalidation.IsDNS1123Subdomain(v.Deployment)) != 0 ||
		!int32Port(v.ServicePort) || !int32Port(v.TargetPort) {
		return ErrInvalidRoute
	}
	return nil
}

// ValidateRouteReference checks the namespace and name used to address a route.
func ValidateRouteReference(namespace, name string) error {
	if len(utilvalidation.IsDNS1035Label(name)) != 0 || !validateNamespace(namespace) {
		return ErrInvalidRoute
	}
	return nil
}

// ListRoutes returns the platform-managed HTTPRoutes in a namespace, or in all
// namespaces when namespace is empty.
func ListRoutes(ctx context.Context, dyn dynamic.Interface, gw Gateway, namespace string) ([]RouteView, error) {
	list, err := dyn.Resource(httpRoutes).Namespace(namespace).List(ctx, metav1.ListOptions{LabelSelector: ManagedRoutesSelector()})
	if err != nil {
		return nil, err
	}
	addresses, err := GatewayAddresses(ctx, dyn, gw)
	if err != nil {
		return nil, err
	}
	items := make([]RouteView, 0, len(list.Items))
	for i := range list.Items {
		view, err := routeFromObject(&list.Items[i], gw)
		if err != nil {
			return nil, err
		}
		view.Addresses = append(view.Addresses, addresses...)
		items = append(items, view)
	}
	return items, nil
}

// SaveRoute creates or updates a managed HTTPRoute and ensures that the Service
// backing it exists. A changed backend gets a distinct Service so that updates
// never redirect another in-flight or existing route.
func SaveRoute(ctx context.Context, client kubernetes.Interface, dyn dynamic.Interface, gw Gateway, input RouteInput, update bool) (RouteView, error) {
	if err := input.Validate(); err != nil {
		return RouteView{}, err
	}
	routes := dyn.Resource(httpRoutes).Namespace(input.Namespace)
	var existing *unstructured.Unstructured
	var err error
	if update {
		existing, err = routes.Get(ctx, input.Name, metav1.GetOptions{})
		if err != nil {
			return RouteView{}, err
		}
		if existing.GetLabels()[managedLabel] != managedValue {
			return RouteView{}, conflict("httproutes", input.Name)
		}
	} else {
		_, err = routes.Get(ctx, input.Name, metav1.GetOptions{})
		if err == nil {
			return RouteView{}, conflict("httproutes", input.Name)
		}
		if !apierrors.IsNotFound(err) {
			return RouteView{}, err
		}
	}
	deployment, err := client.AppsV1().Deployments(input.Namespace).Get(ctx, input.Deployment, metav1.GetOptions{})
	if err != nil {
		return RouteView{}, err
	}
	if deployment.Spec.Selector == nil || len(deployment.Spec.Selector.MatchLabels) == 0 || len(deployment.Spec.Selector.MatchExpressions) != 0 {
		return RouteView{}, ErrUnsupportedDeployment
	}
	selector := deployment.Spec.Selector.MatchLabels
	key, err := json.Marshal(struct {
		Route    RouteInput
		Selector map[string]string
	}{RouteInput{Name: input.Name, Namespace: input.Namespace, Deployment: input.Deployment, ServicePort: input.ServicePort, TargetPort: input.TargetPort}, selector})
	if err != nil {
		return RouteView{}, err
	}
	sum := sha256.Sum256(key)
	serviceName := "vibe-" + hex.EncodeToString(sum[:10])
	if err := ensureGateway(ctx, dyn, gw); err != nil {
		return RouteView{}, err
	}
	service := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: serviceName, Namespace: input.Namespace, Labels: map[string]string{managedLabel: managedValue}},
		Spec:       corev1.ServiceSpec{Selector: selector, Ports: []corev1.ServicePort{{Name: "http", Port: input.ServicePort, TargetPort: intstr.FromInt32(input.TargetPort), Protocol: corev1.ProtocolTCP}}},
	}
	if err := ensureService(ctx, client, service); err != nil {
		return RouteView{}, err
	}
	obj := routeObject(input, serviceName, gw)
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
		return RouteView{}, err
	}
	return routeFromObject(obj, gw)
}

// DeleteRoute removes a managed HTTPRoute while preserving its Service, the
// shared Gateway and the GatewayClass.
func DeleteRoute(ctx context.Context, dyn dynamic.Interface, namespace, name string) error {
	if err := ValidateRouteReference(namespace, name); err != nil {
		return err
	}
	routes := dyn.Resource(httpRoutes).Namespace(namespace)
	obj, err := routes.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if obj.GetLabels()[managedLabel] != managedValue {
		return conflict("httproutes", name)
	}
	uid, version := obj.GetUID(), obj.GetResourceVersion()
	return routes.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &version}})
}
