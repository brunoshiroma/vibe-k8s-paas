# Local development

For the full setup, including the VS Code Dev Container, see the [README](../README.md).

Requirements for the application stack: Docker with Compose v2 (or Podman with `podman-compose`) and Make. Go 1.22 and Node.js 22 are needed to run the backend and frontend directly on the host. Kind and Helm are optional and only needed for the local cluster.

Generate and preserve `BOOTSTRAP_TOKEN` and `KUBECONFIG_ENCRYPTION_KEY` as described in the README before starting the stack. The same encryption key is required on subsequent starts.

```sh
make dev
make kind-up
make envoy-up
make test
```

Portal: http://localhost:3000

API: http://localhost:8080

API health check: http://localhost:8080/healthz

Kind exposes HTTP ingress on host port 8081 and HTTPS on 8443. `make kind-up` and `make envoy-up` create a cluster and install Envoy Gateway; they do not deploy the application to Kubernetes.
When the API and worker run in Docker Compose, follow [Kind com Docker Compose](../README.md#kind-com-docker-compose) to attach both to the Kind network and use an internal kubeconfig; the host's `127.0.0.1` address is not reachable as localhost from the containers.

### Envoy Gateway with MetalLB (no port-forward)

MetalLB gives `LoadBalancer` Services an IP from the Docker `kind` network, so the Envoy Gateway proxy gets a reachable address:

```sh
make kind-up
make metallb-up   # installs MetalLB; pool = <kind subnet prefix>.255.200-250 (override with METALLB_POOL_RANGE)
make envoy-up
make gateway-up   # GatewayClass "eg" + Gateway "vibe-gateway" (HTTP :80); prints the assigned IP
```

The printed IP is reachable only where the Docker `kind` network is routable: directly on a Linux Docker host (`curl -H 'Host: app.example.com' http://<IP>/`). It is not reachable from your machine when Kind runs in a Dev Container (Docker-in-Docker) or on macOS/Windows. In that case run:

```sh
make gateway-proxy   # localhost:8082 -> Gateway IP:80, bound to 127.0.0.1
curl -H 'Host: app.example.com' http://localhost:8082/
```

The Dev Container forwards port 8082 to your machine (reload or reopen the container, or add the port in the Ports panel). In a browser, map the hostname to `127.0.0.1` in your hosts file and open `http://app.example.com:8082/`. Re-run `make gateway-proxy` if the Gateway IP changes.

Publish apps from the portal (**Rotas HTTP**) or with `POST /api/v1/clusters/{cluster}/routes`: the request returns `202` with a job, and the worker creates an `HTTPRoute` whose `parentRefs` point to `vibe-gateway` in `envoy-gateway-system`, plus a Service for the Deployment. Poll `GET /api/v1/jobs/{id}` for the outcome. Override the Gateway with the API and worker variables `GATEWAY_NAMESPACE`, `GATEWAY_NAME` and `GATEWAY_CLASS`.

Podman:

```sh
make podman-up
```

Stop containers:

```sh
make down
```
