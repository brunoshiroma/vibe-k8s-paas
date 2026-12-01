.PHONY: dev compose-up podman-up down migrate test kind-up metallb-up envoy-up gateway-up gateway-proxy
compose-up:
	@if docker network inspect kind >/dev/null 2>&1; then \
		docker compose --env-file .env -f deploy/compose/docker-compose.yml -f deploy/compose/docker-compose.kind.yml up --build -d; \
	else \
		docker compose --env-file .env -f deploy/compose/docker-compose.yml up --build -d; \
	fi
podman-up:
	podman-compose -f deploy/podman/podman-compose.yml up --build -d
down:
	docker compose -f deploy/compose/docker-compose.yml down
migrate:
	@echo "PostgreSQL migrations are not yet installed in this MVP skeleton"
test:
	cd backend && go test ./... && cd ../frontend && npm run build
kind-up:
	kind create cluster --name vibe --config deploy/kind/kind-cluster.yaml
metallb-up:
	sh deploy/metallb/install.sh
envoy-up:
	helm upgrade --install envoy-gateway oci://docker.io/envoyproxy/gateway-helm \
		--namespace envoy-gateway-system --create-namespace \
		-f deploy/helm/envoy-gateway-values.yaml
	kubectl -n envoy-gateway-system wait --for=condition=Available deployment/envoy-gateway --timeout=180s
gateway-up:
	kubectl apply -f deploy/gateway/gateway.yaml
	kubectl -n envoy-gateway-system wait --for=condition=Programmed gateway/vibe-gateway --timeout=120s
	@kubectl -n envoy-gateway-system get gateway vibe-gateway -o jsonpath='Gateway address: {.status.addresses[0].value}{"\n"}'
dev: compose-up
gateway-proxy:
	@ip=$$(kubectl -n envoy-gateway-system get gateway vibe-gateway -o jsonpath='{.status.addresses[0].value}'); \
	[ -n "$$ip" ] || { echo "vibe-gateway has no address yet; run make gateway-up" >&2; exit 1; }; \
	docker rm -f vibe-gateway-proxy >/dev/null 2>&1 || true; \
	docker run -d --name vibe-gateway-proxy --restart unless-stopped --network kind -p 127.0.0.1:8082:80 \
		alpine/socat tcp-listen:80,fork,reuseaddr tcp:$$ip:80 >/dev/null; \
	echo "Gateway $$ip:80 -> localhost:8082"
