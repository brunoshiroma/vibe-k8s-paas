## Plan: Plataforma de gerenciamento Kubernetes

**TL;DR:** Construir um MVP modular com API Go, PostgreSQL, fila de jobs, React/TypeScript e Kubernetes como destino, oferecendo provisionamento Kind/kubeadm, operações abstratas e ingress via Envoy Gateway/Gateway API. Docker Compose e Podman serão usados para executar a camada de controle localmente; a criação de clusters Kubernetes ocorrerá via Kind local ou kubeadm remoto.

**Escopo do MVP**
- Produto SaaS self-hosted para organizações com membros e papéis.
- API REST versionada em `/api/v1`, documentação OpenAPI 3.1 e autenticação OIDC/OAuth2, além de tokens de API.
- Suporte inicial a Kind local e kubeadm em servidores Linux existentes.
- Operações em namespaces, Deployments, Pods, Services, ConfigMaps, Secrets, Jobs/CronJobs e StatefulSets básicos.
- Gateway API e Envoy Gateway para criação e alteração de `Gateway`, `HTTPRoute`, `GRPCRoute` e recursos compatíveis.
- Auditoria de ações, status assíncrono de jobs e isolamento por organização/projeto/namespace.
- Fora do MVP: marketplace, billing, autoscaling avançado, backup multinuvem e controle direto de xDS/Envoy internals.

### 1. Estrutura da solução

Criar uma monorepo com boundaries claros:

- `backend/`: API Go, domínio, repositórios, adaptador Kubernetes e workers.
- `frontend/`: React, TypeScript, Vite, MUI ou Ant Design e TanStack Query/Table.
- `deployments/`: Kind, Helm, Docker Compose, Podman, manifests Gateway API e Envoy Gateway.
- `docs/`: OpenAPI, arquitetura, execução local e operações.
- `tests/`: testes de integração e E2E.

Usar arquitetura em camadas no backend: HTTP handlers, use cases/domínio, ports/adapters e infraestrutura Kubernetes/PostgreSQL/queue. A API não expõe objetos Kubernetes arbitrários nem recebe manifests como único mecanismo de operação no MVP.

### 2. Modelo de dados e isolamento

PostgreSQL armazenará:
- `organizations`, `users`, `memberships`, `roles`, `api_tokens`.
- `projects`, `namespaces`, `cluster_credentials` (kubeconfig cifrado), `clusters` e `cluster_nodes`.
- `jobs`, `audit_events`, `gateway_configurations` e `route_configurations`.

Cada recurso deve portar `organization_id` e `project_id` conforme aplicável. Autorizar toda operação com RBAC local antes de consultar o Kubernetes. Gerar namespaces por projeto em vez de permitir nomes arbitrários globais.

### 3. API Go

Definir um contrato inicial em `/api/v1`:
- Autenticação/sessões e tokens.
- Organizações e membros: CRUD mínimo e papéis `owner`, `admin`, `operator`, `viewer`.
- Projetos/namespaces: criar, listar, obter, excluir e sincronizar status.
- Clusters: registrar kubeconfig, testar conectividade, criar com Kind/kubeadm, listar nós, health, upgrade e excluir.
- Workloads: criar, deletar, obter, listar, escalar, reiniciar e listar Pods, eventos e logs.
- Rede: Services, ConfigMaps, Secrets, Jobs/CronJobs e StatefulSets.
- Envoy/Gateway: criar, alterar e excluir Gateways, listeners TLS, HTTPRoutes, GRPCRoutes e políticas básicas de retry/timeouts.
- Jobs: obter progresso, logs e eventos de provisionamento/deploy.
- Auditoria: filtros por organização, usuário, recurso e período.

A API devolverá erros RFC 7807, IDs/correlation headers e DTOs estáveis. Operações mutáveis críticas terão jobs assíncronos. Adotar rate limits, CORS restritivo, validação de entrada, timeouts e circuit breaking nas conexões Kubernetes.

### 4. Provisionamento Kubernetes

Criar um worker separado com tipos de job versionados:
- `cluster.kind.create` para Kind em Docker/Podman.
- `cluster.kubeadm.create` para bootstrap remoto por SSH, com etapas, idempotência e rollback seguro.
- `cluster.validate`, `cluster.health`, `cluster.upgrade` e `cluster.delete`.

Armazenar um `operation_id` e linhas de progresso. Usar kubeconfig cifrado em repouso, nunca em logs ou URLs. Kind deve criar uma rede local, workers opcionais e registrar o cluster no PostgreSQL. kubeadm deve validar SO, recursos, portas e conectividade; então gerar um plano visível antes da execução. A primeira versão não realizará upgrades automáticos entre versões Kubernetes.

### 5. Abstração Kubernetes

Usar os clientes oficiais Kubernetes e Gateway API do ecossistema Go. Toda abstração será feita por adapters com interfaces de domínio. Manter o provider agnóstico a `kubectl`: o portal chama a API Go, que usa client-go ou templates tipados, sem shells na aplicação para operações usuais.

Armazenar manifests gerados em artefato interno apenas quando necessário para auditoria e drift detection. Impedir secret values em eventos de auditoria e logs.

### 6. Portal web

Criar páginas:
- Login, seleção de organização e dashboard de capacidade/health.
- Clusters: cadastro, criação Kind/kubeadm, status, nós e jobs.
- Projetos/namespaces: visão geral e recursos.
- Workloads: tabela, detalhes, YAML sanitized-read-only, logs, escalonamento e reinício.
- Networking: Services, Gateways, HTTPRoutes, hosts, backend refs e certificates.
- Secrets/ConfigMaps: listagem segura e editor protegido.
- Usuários/RBAC e auditoria.

Usar refresh por polling inicialmente e SSE para progresso de jobs; WebSockets ficam fora do MVP. Mostrar impactos das alterações e exigir confirmação para delete, escala zero e operações destrutivas.

### 7. Envoy Gateway

Instalar CRDs da Gateway API compatíveis e Envoy Gateway via Helm no cluster. Os namespaces devem criar uma `GatewayClass` administrada pela plataforma e Gateways por projeto conforme políticas. A API criará recursos padrão Kubernetes, não configurações Envoy privadas.

Fluxos:
- Registrar domínio/hostname e serviço backend.
- Validar que hostname não pertence a outro projeto, conforme política global.
- Criar Listener HTTP/HTTPS e HTTPRoute; referência a `Secret` TLS é opcional ou via certificado gerenciado.
- Integração com cert-manager fica como opção configurável no MVP; certificados próprios aceitos inicialmente.
- Expor health/status de `Gateway` e referências resolvidas do backend.

A configuração inicial pode suportar HTTPRoute, redirect HTTP→HTTPS, headers, split traffic, retries e timeouts. Não incluir regras customizadas de xDS.

### 8. Execução local

Docker Compose será o ambiente principal: PostgreSQL, Redis/NATS, API, worker, frontend e um Kind cluster opcional iniciado sob profile. Podman Compose terá o mesmo conjunto via arquivo separado ou profiles adaptados, com publish ports consistentes e volumes nomeados.

Adicionar scripts de bootstrap:
- `make dev`, `make compose-up`, `make podman-up`, `make down`, `make migrate` e `make test`.
- Docker Compose em `deploy/compose/docker-compose.yml`.
- Podman em `deploy/podman/podman-compose.yml` ou `podman kube play` modular.
- Criar um Kind configurado com control-plane, um worker, porta de ingress e Envoy Gateway.

### 9. Segurança e observabilidade

- OIDC/OAuth2 com PKCE no portal e RBAC server-side.
- Segredos cifrados com chave gerenciada por ambiente; nunca commitados.
- TLS para tráfego externo; HTTP somente em desenvolvimento local.
- Service account/Kubeconfig com privilégios mínimos por cluster quando suportado.
- NetworkPolicies, Pod Security Standards e containers non-root nas imagens oficiais.
- Prometheus, OpenTelemetry e logs estruturados para API, worker e portal.
- Audit log append-only, correlation IDs e redaction de dados sensíveis.

### 10. Testes e CI/CD

- Testes unitários para domínio, validações, RBAC e transformers Kubernetes/Gateway API.
- Integração com testcontainers PostgreSQL/Redis e client-go fake.
- Kind E2E para deploy de serviço e route HTTP via Envoy Gateway.
- Frontend com Vitest/Testing Library e Playwright para jornadas principais.
- API contract tests com OpenAPI.
- Pipelines de lint, vet, testes, build, images e SBOM/scan de vulnerabilidades.

## Arquivos relevantes

- `backend/cmd/api/main.go`
- `backend/cmd/worker/main.go`
- `backend/internal/domain/`
- `backend/internal/adapters/kubernetes/`
- `backend/internal/adapters/gateway/`
- `backend/internal/adapters/postgres/`
- `backend/api/openapi.yaml`
- `frontend/src/`
- `deploy/compose/docker-compose.yml`
- `deploy/podman/podman-compose.yml`
- `deploy/kind/kind-cluster.yaml`
- `deploy/helm/envoy-gateway-values.yaml`
- `docs/architecture.md`

## Verificação

1. Validar `docker compose config` e subir API, worker, banco, frontend e métricas.
2. Validar o mesmo ambiente com Podman Compose.
3. Criar um cluster Kind e confirmar que todos os nós ficam Ready.
4. Instalar Envoy Gateway e verificar a classe `GatewayClass` da plataforma.
5. Criar namespace, Deployment e Service pela API; confirmar rollout e health.
6. Criar Gateway/HTTPRoute pela API e acessar uma aplicação via hostname local.
7. Testar RBAC, auditoria e isolamento entre duas organizações/projetos.
8. Executar testes unitários, integração, contract e E2E no CI.

## Decisões

- Backend Go e frontend React/TypeScript.
- Provisionamento Kind + kubeadm.
- Envoy por Gateway API.
- PostgreSQL como source of truth da camada de controle e client-go como adapter Kubernetes.
- Multi-tenancy com organizações, papéis e namespaces por projeto.
- Docker Compose e Podman Compose como ambientes locais reproduzíveis.
