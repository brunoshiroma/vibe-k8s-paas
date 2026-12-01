package ports

import (
	"context"
	"github.com/vibe-k8s-paas/backend/internal/domain"
)

type ClusterStore interface {
	List(context.Context, string) ([]domain.Cluster, error)
}
type JobQueue interface { Enqueue(context.Context, domain.Job) error }
