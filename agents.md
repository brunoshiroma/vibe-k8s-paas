# Diretrizes para agentes

Estas diretrizes se aplicam a todo o repositório. Faça alterações pequenas e focadas, preserve os padrões existentes e não introduza dependências ou ferramentas sem necessidade.

## Regras gerais

- Leia o código e a documentação relacionados antes de alterar comportamento. Reutilize padrões e abstrações existentes.
- Prefira implementações simples, explícitas e tipadas. Trate erros na origem; não os esconda com valores padrão, `catch` genérico ou sucesso simulado.
- Mantenha documentação e testes atualizados quando uma mudança alterar comportamento ou contratos.
- Não inclua credenciais, tokens, kubeconfigs, dados sensíveis ou arquivos locais gerados no repositório.
- **Nunca faça commits.** Não execute `git commit`, não altere o histórico e deixe as mudanças no worktree para revisão do usuário.

## Go (backend)

- Use `gofmt` em todo código Go alterado e mantenha imports organizados. Prefira os nomes idiomáticos de Go: `MixedCaps`, nomes curtos e claros e comentários de documentação para APIs exportadas.
- Siga a separação existente entre domínio, portas, adaptadores e casos de uso. Mantenha regras de negócio fora dos handlers e detalhes de infraestrutura fora do domínio.
- Propague erros com contexto útil; não descarte erros nem use `panic` para fluxo normal. Respeite `context.Context` em operações com I/O e cancelamento.
- Use tipos concretos e validação explícita nas fronteiras. Evite estado global mutável e concorrência sem sincronização clara.
- Escreva testes de tabela para variações de entrada e casos de erro; mantenha os testes isolados e determinísticos.
- Valide alterações com `cd backend && go test ./...`; use `go vet ./...` quando disponível e pertinente.

## TypeScript e React (frontend)

- Preserve o modo estrito do TypeScript. Tipifique dados e props; evite `any`, coerções desnecessárias e supressões de erros do compilador.
- Use componentes funcionais, hooks para estado e efeitos, e mantenha componentes focados. Não duplique estado que possa ser derivado; modele estados de carregamento, vazio e erro explicitamente.
- Mantenha efeitos colaterais em handlers ou hooks apropriados, limpe efeitos que criem recursos e evite chamadas de rede duplicadas.
- Trate respostas externas como dados não confiáveis: valide entradas, verifique respostas HTTP e não exponha tokens ou segredos em URLs, logs ou armazenamento persistente.
- Siga a configuração do TypeScript e os padrões de estilo já presentes. Use formatação consistente e, na ausência de configuração específica, prefira dois espaços, aspas duplas e ponto e vírgula, sem reformatar arquivos não relacionados.
- Valide alterações com `cd frontend && npm run build` (inclui `tsc -b` e a compilação Vite).

## Kubernetes e manifests

- Prefira manifests declarativos e idempotentes. Use nomes e namespaces explícitos, labels consistentes e seletores que correspondam exatamente aos recursos associados.
- Defina requests e limits de CPU/memória, probes adequadas e um `securityContext` com privilégio mínimo quando o tipo de workload permitir.
- Use `ServiceAccount` e RBAC com o menor conjunto de permissões necessário; não use `cluster-admin` como atalho.
- Não exponha serviços ou portas publicamente sem requisito explícito. Proteja segredos: não grave valores sensíveis em manifests, exemplos, logs ou imagens.
- Mantenha YAML legível, com indentação de dois espaços e campos relevantes organizados de forma consistente. Preserve compatibilidade com as versões e recursos já adotados pelo projeto.
- Valide manifests com as ferramentas disponíveis (por exemplo, `kubectl apply --dry-run=client` ou `helm lint`) e revise o diff antes de concluir. Não aplique mudanças a clusters reais sem pedido explícito.

## Verificação e entrega

- Execute a menor verificação que cubra a alteração; para backend e frontend juntos, use `make test`.
- Revise o diff para confirmar que contém apenas mudanças necessárias e informe claramente o que foi alterado e quais verificações foram executadas.
