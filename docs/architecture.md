# Architecture

The MVP is a modular monorepository:

- `backend/cmd/api`: versioned HTTP API, health endpoint, authentication/authorization, request validation and job enqueueing.
- `backend/cmd/worker`: RabbitMQ consumer that applies Kubernetes mutations and records job outcomes.
- `backend/internal/domain`: cluster, organization and project models plus the persisted job model.
- `backend/internal/jobs`: payload contracts published to the queue.
- `backend/internal/k8sops`: Deployment, HTTPRoute, Service and Gateway operations shared by the worker and the read views.
- `backend/internal/ports`: ports for persistence and the job queue.
- `backend/internal/adapters`: Kubernetes, Gateway API, PostgreSQL and RabbitMQ implementations.
- `frontend`: React/Vite control portal, including job polling.
- `deploy`: Docker Compose, Podman Compose, Kind and Envoy Gateway configuration.

PostgreSQL is the source of truth for registered clusters, token hashes, cluster permissions, audit records and asynchronous jobs. Kubeconfigs are encrypted with AES-256-GCM using a key supplied outside the database. Cluster and user registry changes are synchronous local database transactions with audit records; they do not mutate Kubernetes.

Kubernetes remains the runtime source for workloads and Gateway API resources. Changes that mutate Kubernetes (deployment creation and HTTP route creation, update and deletion) are asynchronous:

1. The API authorizes the caller, validates the request and inserts a `queued` row in `vibe_jobs` together with its audit record in one transaction.
2. The API publishes a durable message to RabbitMQ and waits for the publisher confirm. A failed publication marks the job as `failed` and returns `503`; a successful one returns `202` with a `Location` header.
3. The worker claims the job (`running`), fetches and decrypts the kubeconfig from PostgreSQL, applies the operation through `internal/k8sops`, and records `succeeded` or `failed` with a sanitized reason and result.
4. Clients poll `GET /api/v1/jobs/{id}`. The terminal transition is guarded so redelivered messages cannot overwrite a finished job.

The queue payload contains only non-secret values (names, image, ports, hostname). Kubeconfigs never enter the queue, audit events or logs. Kubernetes error text is never returned to clients; `k8sops.DescribeError` maps failures to a safe description. Delivery is at least once, and a worker crash between the Kubernetes call and the job update may leave the job in `running` while the change was already applied.

Read endpoints (lists, namespaces, cluster status and route listing) remain synchronous. Route provisioning may partially succeed; Services and shared Gateway resources are preserved on route deletion. Other workload mutations are not implemented.
