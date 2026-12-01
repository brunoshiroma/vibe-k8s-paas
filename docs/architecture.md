# Architecture

The MVP is a modular monorepository:

- `backend/cmd/api`: versioned HTTP API and health endpoint.
- `backend/cmd/worker`: separate queue consumer for provision and deployment jobs.
- `backend/internal/domain`: organization, project, cluster and job models.
- `backend/internal/ports`: ports for persistence and queues.
- `backend/internal/adapters`: Kubernetes, Gateway API and PostgreSQL implementations.
- `frontend`: React/Vite control portal.
- `deploy`: Docker Compose, Podman Compose, Kind and Envoy Gateway configuration.

PostgreSQL is the source of truth for registered clusters, token hashes and cluster permissions. Kubeconfigs are encrypted with AES-256-GCM using a key supplied outside the database. Cluster and user registry changes are synchronous local database transactions with audit records; they do not mutate Kubernetes. Kubernetes remains the runtime source for workloads and Gateway API resources. Deployment creation and HTTP route mutations are synchronous, require write or admin access, and record an attempt with a correlation ID before calling Kubernetes. The audit record does not imply success and a timeout can leave the result unknown. Route provisioning may partially succeed; Services and shared Gateway resources are preserved on route deletion. Other workload mutations and queued jobs are not implemented. Secret values must never enter audit events or logs.
