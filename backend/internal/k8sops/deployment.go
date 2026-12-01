package k8sops

import (
	"context"
	"errors"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilvalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
)

// ErrInvalidDeployment reports a locally rejected deployment specification.
var ErrInvalidDeployment = errors.New("use a Kubernetes label for name, a valid namespace and image, non-negative replicas and a port from 1 to 65535")

// DeploymentSpec describes a Deployment created by the platform.
type DeploymentSpec struct {
	Name      string
	Namespace string
	Image     string
	Replicas  int32
	Port      int32
}

// Validate checks the deployment fields before they reach Kubernetes.
func (s DeploymentSpec) Validate() error {
	if len(utilvalidation.IsDNS1035Label(s.Name)) != 0 ||
		len(validation.ValidateNamespaceName(s.Namespace, false)) != 0 ||
		s.Image == "" || len(s.Image) > 1024 || strings.ContainsAny(s.Image, " \t\r\n") ||
		s.Replicas < 0 || s.Port < 1 || s.Port > 65535 {
		return ErrInvalidDeployment
	}
	return nil
}

// Resource is the API view of a Deployment or other listed workload.
type Resource struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	Status    string `json:"status,omitempty"`
	Ready     int32  `json:"ready"`
	Replicas  int32  `json:"replicas"`
	Type      string `json:"type,omitempty"`
	ClusterIP string `json:"clusterIP,omitempty"`
}

// CreateDeployment creates a Deployment and returns its initial state.
func CreateDeployment(ctx context.Context, client kubernetes.Interface, spec DeploymentSpec) (Resource, error) {
	if err := spec.Validate(); err != nil {
		return Resource{}, err
	}
	labels := map[string]string{"app": spec.Name}
	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: spec.Name, Namespace: spec.Namespace},
		Spec: appsv1.DeploymentSpec{
			Replicas: &spec.Replicas,
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name: spec.Name, Image: spec.Image, Ports: []corev1.ContainerPort{{ContainerPort: spec.Port}},
				}}},
			},
		},
	}
	created, err := client.AppsV1().Deployments(spec.Namespace).Create(ctx, deployment, metav1.CreateOptions{})
	if err != nil {
		return Resource{}, err
	}
	var replicas int32
	if created.Spec.Replicas != nil {
		replicas = *created.Spec.Replicas
	}
	return Resource{Name: created.Name, Namespace: created.Namespace, Ready: created.Status.ReadyReplicas, Replicas: replicas}, nil
}
