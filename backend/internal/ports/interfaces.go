package ports

import (
	"context"
	"github.com/vibe-k8s-paas/backend/internal/domain"
)

type ClusterStore interface {
	List(context.Context, string) ([]domain.Cluster, error)
}

// JobQueue publishes asynchronous Kubernetes mutations. Implementations must
// deliver each job at least once.
type JobQueue interface {
	Publish(context.Context, domain.Job) error
	Close() error
}
