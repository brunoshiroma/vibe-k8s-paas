// Package jobs defines the payloads exchanged through the job queue. The
// payloads contain only the values needed to apply a change in Kubernetes;
// kubeconfigs and other secrets are fetched by the worker from the registry.
package jobs

import "encoding/json"

const (
	TypeDeploymentCreate = "deployment.create"
	TypeRouteCreate      = "route.create"
	TypeRouteUpdate      = "route.update"
	TypeRouteDelete      = "route.delete"
)

// DeploymentSpec is the payload of a deployment.create job.
type DeploymentSpec struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	Image     string `json:"image"`
	Replicas  int32  `json:"replicas"`
	Port      int32  `json:"port"`
}

// RouteSpec is the payload of a route.create or route.update job.
type RouteSpec struct {
	Name        string `json:"name"`
	Namespace   string `json:"namespace"`
	Hostname    string `json:"hostname"`
	Deployment  string `json:"deployment"`
	ServicePort int32  `json:"servicePort"`
	TargetPort  int32  `json:"targetPort"`
}

// RouteDelete is the payload of a route.delete job.
type RouteDelete struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
}

// Marshal encodes a payload for storage in the job table and the queue.
func Marshal(payload any) (json.RawMessage, error) {
	return json.Marshal(payload)
}
