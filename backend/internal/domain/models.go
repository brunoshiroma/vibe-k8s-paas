package domain

import (
	"encoding/json"
	"time"
)

type Organization struct{ ID, Name string }
type Project struct{ ID, OrganizationID, Name, Namespace string }
type Cluster struct {
	ID, OrganizationID, Name, Provider, Status string
	CreatedAt                                  time.Time
}

// Job status values. A job starts as queued, is claimed as running by a worker
// and ends in one of the terminal states.
const (
	JobQueued    = "queued"
	JobRunning   = "running"
	JobSucceeded = "succeeded"
	JobFailed    = "failed"
)

// Job records an asynchronous Kubernetes mutation. Secret material, such as
// kubeconfigs, is never stored in Payload or Result.
type Job struct {
	ID            string          `json:"id"`
	ClusterID     string          `json:"clusterId"`
	Type          string          `json:"type"`
	Status        string          `json:"status"`
	Result        json.RawMessage `json:"result,omitempty"`
	Error         string          `json:"error,omitempty"`
	CreatedAt     time.Time       `json:"createdAt"`
	StartedAt     *time.Time      `json:"startedAt,omitempty"`
	FinishedAt    *time.Time      `json:"finishedAt,omitempty"`
	Actor         string          `json:"-"`
	CorrelationID string          `json:"-"`
	Payload       json.RawMessage `json:"-"`
}
