# Vibe K8s PaaS

MVP de uma plataforma de controle para workloads Kubernetes. O repositório contém uma API e um worker em Go, um portal React/Vite, RabbitMQ para processamento assíncrono e configurações locais para Docker Compose, Podman e Kind. Consulte [docs/architecture.md](docs/architecture.md) para detalhes da arquitetura.

> O projeto ainda é um MVP: listagens, criação de deployments e gerenciamento de rotas HTTP são funcionais. Criações e alterações no Kubernetes são enfileiradas no RabbitMQ e aplicadas pelo worker; escala e exclusão de deployments ainda não estão implementadas.

## Pré-requisitos

Para executar a aplicação localmente:

- Docker com Docker Compose v2, ou Podman com `podman-compose`;
- Make.
- OpenSSL para gerar as credenciais locais.

Para desenvolver sem container, instale também Go 1.22 e Node.js 22 com npm. Kind e Helm são opcionais e necessários somente para os comandos de cluster descritos abaixo.

## Executar com Docker Compose

Na primeira execução, gere as credenciais na raiz do repositório e guarde-as em local seguro:

```sh
export BOOTSTRAP_TOKEN="$(openssl rand -hex 32)"
export KUBECONFIG_ENCRYPTION_KEY="$(openssl rand -base64 32)"
make dev
```

Nas próximas execuções, defina as mesmas variáveis com os valores guardados antes de executar `make dev`; não gere uma nova chave para um banco existente.

Esse comando constrói as imagens e inicia PostgreSQL, RabbitMQ, API, worker e portal em segundo plano. Acesse:

- Portal: <http://localhost:3000>
- API: <http://localhost:8080>
- Verificação de saúde: <http://localhost:8080/healthz>
- RabbitMQ (management): <http://localhost:15672> (usuário `vibe`; senha definida por `RABBITMQ_PASSWORD`, padrão `vibe-local`)

Para acompanhar os serviços ou pará-los:

```sh
docker compose -f deploy/compose/docker-compose.yml logs -f
make down
```

Os dados do PostgreSQL ficam no volume `postgres-data` e permanecem após `make down`. Para removê-los também, execute `docker compose -f deploy/compose/docker-compose.yml down -v`.

Por padrão, o Compose usa a senha local `vibe-local` para o PostgreSQL e para o RabbitMQ. É possível substituí-las definindo `POSTGRES_PASSWORD` e `RABBITMQ_PASSWORD` no ambiente antes de iniciar os serviços. Não use as senhas padrão fora do desenvolvimento local.

**Guarde a chave de criptografia**: ela deve permanecer a mesma entre reinícios. Se for perdida ou alterada, os kubeconfigs já cadastrados não poderão ser descriptografados. Armazene a chave e o token de administrador em um gerenciador de segredos, fora do repositório. O token de administrador precisa ter ao menos 32 caracteres e deve ser aleatório. Sua substituição invalida o token anterior. Em produção, use TLS para o portal, a API e a conexão PostgreSQL, além de credenciais próprias para o banco.

### Podman

Para iniciar a mesma stack usando Podman:

```sh
make podman-up
```

Para pará-la:

```sh
podman-compose -f deploy/podman/podman-compose.yml down
```

## Desenvolvimento e testes

Com Go 1.22 e Node.js 22 instalados, execute os testes do backend e a compilação de produção do frontend:

```sh
make test
```

Para executar os serviços de desenvolvimento separadamente:

```sh
cd backend && go run ./cmd/api
```

Em outro terminal:

```sh
cd frontend && npm install && npm run dev
```

O servidor Vite fica em <http://localhost:5173>. A API inicia em <http://localhost:8080>; configure `PORT` para alterar essa porta. O worker pode ser executado com `cd backend && go run ./cmd/worker`.
O servidor Vite encaminha `/api` e `/healthz` para `http://localhost:8080`; use `API_PROXY_TARGET` para alterar o destino. Para executar a API diretamente, defina `DATABASE_URL`, `RABBITMQ_URL`, `BOOTSTRAP_TOKEN` e `KUBECONFIG_ENCRYPTION_KEY` no ambiente. O worker exige `DATABASE_URL`, `RABBITMQ_URL`, `KUBECONFIG_ENCRYPTION_KEY` e as variáveis `GATEWAY_*`. A API cria as tabelas necessárias ao iniciar e precisa ter acesso ao PostgreSQL e ao RabbitMQ.

Status do cluster: `GET /api/v1/clusters/{cluster}/status` retorna `online`, `degraded` (algum node não está `Ready`) ou `offline`, com contagem de nodes e latência. O portal consulta esse endpoint por polling e usa o intervalo informado pela API (`refreshIntervalSeconds`). Configure-o com `CLUSTER_STATUS_REFRESH_SECONDS` (padrão `30`, entre `5` e `3600`). WebSocket não é usado: o navegador não consegue enviar o header `Authorization` em conexões WebSocket, e o token não deve ir na URL.

## Conectar clusters e consultar workloads

A API usa tokens bearer. O token de bootstrap é um administrador global; use-o apenas para cadastrar clusters e usuários. Cada usuário criado recebe um token aleatório **uma única vez** e começa sem acesso a clusters. Tokens de usuários são armazenados apenas como hashes. A exclusão de um usuário invalida seu token.

Para cadastrar um cluster, gere um kubeconfig independente cujo endereço seja acessível **de onde a API está executando** (exemplo requer `kubectl` e `jq`). Para Kind com a API em Docker Compose, siga a seção [Kind com Docker Compose](#kind-com-docker-compose), pois `127.0.0.1` no kubeconfig do host não aponta para o host de dentro do container:

```sh
umask 077
KUBECONFIG_FILE="$(mktemp)"
kubectl config view --raw --flatten --minify > "$KUBECONFIG_FILE"
jq -n --arg name "local" --rawfile config "$KUBECONFIG_FILE" \
  '{name:$name,kubeconfig:$config}' |
  curl -sS -X POST http://localhost:8080/api/v1/clusters \
    -H "Authorization: Bearer $BOOTSTRAP_TOKEN" \
    -H 'Content-Type: application/json' --data-binary @-
rm "$KUBECONFIG_FILE"
```

O arquivo contém credenciais: proteja-o e remova-o após o cadastro. A API aceita somente kubeconfigs com servidor HTTPS, CA e certificados incorporados, sem plugins `exec`, provedores externos, referências a arquivos, proxy ou verificação TLS desativada. O cadastro valida a configuração, mas não testa a conexão. As credenciais Kubernetes devem permitir listar services, deployments e pods e, para criação, criar deployments nos namespaces desejados.

Crie um usuário e anote o `id` e o `token` retornados:

```sh
curl -sS -X POST http://localhost:8080/api/v1/users \
  -H "Authorization: Bearer $BOOTSTRAP_TOKEN" \
  -H 'Content-Type: application/json' -d '{"name":"leitor"}'
```

Conceda acesso substituindo os IDs pelos valores retornados:

```sh
curl -sS -X PUT "http://localhost:8080/api/v1/clusters/CLUSTER_ID/permissions/USER_ID" \
  -H "Authorization: Bearer $BOOTSTRAP_TOKEN" \
  -H 'Content-Type: application/json' -d '{"role":"read"}'
```

As permissões por cluster são `read`, `write` e `admin`; todas permitem leitura, `write` e `admin` permitem criar deployments e gerenciar rotas HTTP, e `admin` também pode gerenciar permissões desse cluster. O administrador global pode remover um cadastro com `DELETE /api/v1/clusters/{id}` sem excluir o cluster Kubernetes, e remover usuários com `DELETE /api/v1/users/{id}`. Permissões podem ser revogadas com `DELETE /api/v1/clusters/{id}/permissions/{user}`. Alterações de cadastro e tentativas de escrita no Kubernetes são registradas na tabela `vibe_audit`, sem tokens ou kubeconfigs.

No portal, informe o token do usuário, selecione o cluster e, opcionalmente, filtre por namespace. O token permanece apenas na memória da página. Listar todos os namespaces exige permissão Kubernetes em todo o cluster; se a credencial estiver restrita a um namespace, aplique o filtro correspondente. As rotas e seus contratos estão em [backend/api/openapi.yaml](backend/api/openapi.yaml). Não exponha a API ou o portal via HTTP fora de um ambiente local confiável.

### Criar deployment

No portal, selecione o cluster e use o formulário **Criar deployment**. Todos os campos são editáveis e começam com nome `nginx`, namespace `default`, imagem `nginx:stable`, uma réplica e porta de container `80`. O namespace precisa existir. Também é possível criar com os mesmos padrões pela API:

```sh
curl -sS -X POST "http://localhost:8080/api/v1/clusters/CLUSTER_ID/deployments" \
  -H "Authorization: Bearer $USER_TOKEN" \
  -H 'Content-Type: application/json' -d '{}'
```

Envie `name`, `namespace`, `image`, `replicas` e `port` para substituir os padrões. A criação é assíncrona: a API valida a requisição, grava um job em `vibe_jobs`, registra a tentativa em `vibe_audit`, publica no RabbitMQ e responde `202` com o job e o header `Location`. O worker cria o Deployment; acompanhe o resultado em `GET /api/v1/jobs/{id}`. Sucesso significa que o Kubernetes aceitou o Deployment, não que os pods ficaram prontos. Não cria Service nem expõe a aplicação.

### Operações assíncronas com RabbitMQ

Criação de deployments e criação, edição e exclusão de rotas HTTP passam por uma fila durável (`vibe.jobs`). O fluxo é:

1. A API autoriza, valida o corpo, grava o job (`queued`) e a auditoria em uma transação.
2. A API publica a mensagem com confirmação do broker; se a publicação falhar, o job é marcado como `failed` e a API responde `503`.
3. O worker consome a mensagem, busca e descriptografa o kubeconfig do cluster, aplica a alteração no Kubernetes e grava `succeeded` ou `failed` com um motivo sanitizado.
4. O cliente consulta `GET /api/v1/jobs/{id}` até o estado terminal. O portal faz esse acompanhamento automaticamente.

A entrega é pelo menos uma vez. Um worker pode receber a mesma mensagem após falha de conexão; jobs já concluídos são ignorados. Kubeconfigs nunca entram no payload da fila nem nos logs; o worker os obtém do PostgreSQL usando a mesma `KUBECONFIG_ENCRYPTION_KEY` da API.

## Dev Container no VS Code

O diretório `.devcontainer` configura um ambiente com Go 1.22, Node.js 22 e Docker-in-Docker, permitindo executar os comandos Compose sem instalar essas ferramentas no host.

1. Instale Docker ou Moby no host e o VS Code com a extensão **Dev Containers**.
2. Abra a raiz do repositório no VS Code.
3. Execute **Dev Containers: Reopen in Container** pela paleta de comandos.
4. No terminal do container, execute `make dev`.
5. Abra a porta 3000 para o portal ou a porta 8080 para a API.

O container inclui Go 1.22, Node.js 22 e um daemon Docker-in-Docker; não depende do socket Docker do host. Para rodar os testes dentro do container, use `make test`. As portas 5173 (Vite), 5432 (PostgreSQL), 5672 (RabbitMQ AMQP) e 15672 (RabbitMQ management) também são encaminhadas. A primeira abertura constrói o container de desenvolvimento; a primeira execução de `make dev` constrói as imagens da aplicação.

## Cluster Kubernetes local (opcional)

Com Kind e Helm instalados:

```sh
make kind-up
make metallb-up   # opcional: IP de LoadBalancer para o Gateway (Linux)
make envoy-up
make gateway-up   # opcional: cria o Gateway compartilhado e imprime o IP
```

O Kind expõe as portas 8081 (HTTP) e 8443 (HTTPS) no host para ingress. Esses comandos criam um cluster e instalam o Envoy Gateway; **não** fazem deploy da aplicação no cluster.

### Publicar um Deployment por HTTP

Instale o Envoy Gateway e as CRDs da Gateway API no cluster, registre o cluster e conceda ao usuário da plataforma a permissão `write` ou `admin`. O kubeconfig cadastrado também precisa de permissões Kubernetes para consultar Deployments e listar/criar Services, GatewayClasses, Gateways e HTTPRoutes; para editar ou excluir rotas, precisa de `update` ou `delete` em HTTPRoutes. Listagem em todos os namespaces exige as permissões correspondentes em todo o cluster.

No portal, selecione o cluster e, em **Rotas HTTP**, informe nome da rota, namespace, hostname, Deployment existente, porta do Service e porta dos pods. O Deployment deve usar um seletor `matchLabels` não vazio, sem `matchExpressions`. A plataforma cria um Service dedicado e uma HTTPRoute cujo `parentRefs` aponta para o Gateway compartilhado `vibe-gateway` em `envoy-gateway-system` (listener `http`, porta 80). Todas as rotas usam o mesmo endereço e são separadas por hostname, que deve ser único. O Gateway e a GatewayClass `eg` são criados se não existirem (por exemplo, quando `make gateway-up` não foi executado); um Gateway existente nunca é alterado e só é aceito se o listener HTTP da porta 80 não tiver hostname e permitir rotas de todos os namespaces. Os nomes podem ser alterados pelas variáveis da API e do worker `GATEWAY_NAMESPACE`, `GATEWAY_NAME` e `GATEWAY_CLASS`. Rotas criadas por versões anteriores (Gateway `vibe-envoy` por namespace) passam a usar o Gateway compartilhado ao serem editadas. A listagem mostra as condições da rota e os endereços informados pelo Gateway; criação não significa que o controlador já aceitou ou programou a rota. O link **Testar HTTP** abre o hostname na porta HTTP padrão e depende de DNS e acesso externo configurados.

É possível editar hostname, Deployment e portas, ou excluir a HTTPRoute. Services anteriores, Gateway e GatewayClass são preservados para não interromper outros usuários; remova-os manualmente apenas após verificar suas dependências. Falhas e timeouts podem deixar recursos parcialmente criados: consulte as rotas e os recursos Kubernetes antes de repetir ou limpar. As tentativas de criação, atualização e exclusão são auditadas.

**O recurso configura somente HTTP, sem TLS.** Para acesso externo, configure um endereço acessível para o Service do proxy Envoy, DNS e firewall; o endereço reportado pelo Gateway pode não ser acessível externamente. Com `make metallb-up`, o proxy recebe um IP da rede Docker `kind`, acessível diretamente no Linux (a UI mostra um `curl -H 'Host: ...' http://IP/` pronto); em macOS/Windows ou com o Kind dentro do Dev Container (Docker-in-Docker) esse IP não é roteável a partir da sua máquina: use `make gateway-proxy` e acesse `curl -H 'Host: ...' http://localhost:8082/`. Sem MetalLB, os mapeamentos 8081/8443 do Kind não conectam automaticamente o Service do proxy. Para testar localmente, encontre o Service em `kubectl get svc -n envoy-gateway-system`, use `kubectl -n envoy-gateway-system port-forward svc/NOME_DO_SERVICE 8082:80` e teste com `curl -H 'Host: app.example.com' http://localhost:8082/`. Não exponha dados sensíveis por HTTP; configure HTTPS/TLS separadamente.

### Kind com Docker Compose

O cluster `vibe` criado por `make kind-up` publica a API Kubernetes no loopback do host. Para que a API da plataforma no Compose possa acessá-la, conecte o serviço à rede Docker `kind` e use o kubeconfig interno do Kind. É necessário ter `kind` e `jq` instalados. Não altere o kubeconfig usado pelo `kubectl` no host.

Com o cluster e a stack já iniciados, reconstrua a API e o worker (o worker aplica as alterações no cluster):

```sh
docker compose -f deploy/compose/docker-compose.yml \
  -f deploy/compose/docker-compose.kind.yml up -d --build --no-deps api worker
```

Nas próximas inicializações, `make dev` usa automaticamente essa configuração quando a rede Docker `kind` já existe. Se criar o Kind depois de iniciar a stack, execute `make dev` novamente. Ao usar `docker compose` diretamente, inclua também `-f deploy/compose/docker-compose.kind.yml`.

Para um cluster já cadastrado, obtenha seu ID com `GET /api/v1/clusters` e substitua `CLUSTER_ID` abaixo pelo ID retornado. `BOOTSTRAP_TOKEN` deve estar disponível no terminal; não o inclua diretamente no comando.

```sh
curl -fsS http://localhost:8080/api/v1/clusters \
  -H "Authorization: Bearer $BOOTSTRAP_TOKEN"

kind get kubeconfig --name vibe --internal |
  jq -Rs '{kubeconfig: .}' |
  curl -fsS -X PUT "http://localhost:8080/api/v1/clusters/CLUSTER_ID/kubeconfig" \
    -H "Authorization: Bearer $BOOTSTRAP_TOKEN" \
    -H 'Content-Type: application/json' --data-binary @-
```

A atualização mantém o ID e as permissões existentes. Para um cadastro novo, troque o último comando por `POST /api/v1/clusters` e gere o JSON com `jq -Rs '{name: "local", kubeconfig: .}'`. Para outro nome de cluster Kind, substitua `vibe`. Esse kubeconfig interno é acessível somente a partir da rede Docker `kind`. A API requer acesso de leitura no Kubernetes; confira as permissões RBAC das credenciais se a conexão funcionar, mas as listagens forem negadas.

## Comandos disponíveis

| Comando | Descrição |
| --- | --- |
| `make dev` | Constrói e inicia a stack Docker Compose |
| `make compose-up` | Mesmo que `make dev` |
| `make podman-up` | Constrói e inicia a stack Podman |
| `make down` | Para os serviços Docker Compose |
| `make test` | Executa testes Go e build do frontend |
| `make kind-up` | Cria o cluster Kind `vibe` |
| `make metallb-up` | Instala o MetalLB no Kind com um pool da rede Docker `kind` |
| `make envoy-up` | Instala/atualiza o Envoy Gateway no Kind |
| `make gateway-up` | Cria o Gateway compartilhado `vibe-gateway` e mostra seu IP |
| `make gateway-proxy` | Publica o IP do Gateway em `127.0.0.1:8082` (Dev Container, macOS, Windows) |

Mais detalhes de desenvolvimento local estão em [docs/local-development.md](docs/local-development.md).
