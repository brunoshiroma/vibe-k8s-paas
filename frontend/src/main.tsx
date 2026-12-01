import React, { FormEvent, useEffect, useRef, useState } from 'react'
import { createRoot } from 'react-dom/client'
import './styles.css'

type Cluster = { id: string; name: string }
type Resource = {
  name: string
  namespace: string
  status?: string
  ready: number
  replicas: number
  type?: string
  clusterIP?: string
}
type ClusterStatus = {
  state: 'online' | 'degraded' | 'offline'
  nodes?: { total: number; ready: number }
  latencyMs: number
  checkedAt: string
  refreshIntervalSeconds: number
  error?: string
}
type ResourceKind = 'services' | 'deployments' | 'pods'
type Result<T> = { loading: boolean; data: T; error: string }
type Job = {
  id: string
  clusterId: string
  type: string
  status: 'queued' | 'running' | 'succeeded' | 'failed'
  error?: string
  createdAt: string
}
type Route = {
  name: string
  namespace: string
  hostname: string
  deployment: string
  servicePort: number
  targetPort: number
  service: string
  gateway: string
  generation: number
  addresses: string[]
  conditions: { type: string; status: string; reason: string; message: string; observedGeneration?: number }[]
}

const resourceNames: Record<ResourceKind, string> = {
  services: 'Services',
  deployments: 'Deployments',
  pods: 'Pods',
}
const resourceKinds: ResourceKind[] = ['services', 'deployments', 'pods']

function emptyResources(loading: boolean): Record<ResourceKind, Result<Resource[]>> {
  return {
    services: { loading, data: [], error: '' },
    deployments: { loading, data: [], error: '' },
    pods: { loading, data: [], error: '' },
  }
}

async function getItems<T>(path: string, token: string, signal: AbortSignal): Promise<T[]> {
  const response = await fetch(path, {
    headers: { Authorization: `Bearer ${token}` },
    signal,
    cache: 'no-store',
  })
  if (!response.ok) throw new Error(await errorMessage(response))
  const body: { items: T[] } = await response.json()
  if (!Array.isArray(body.items)) throw new Error('Resposta inválida da API')
  return body.items
}

const jobPollMilliseconds = 1500
const jobTimeoutMilliseconds = 120_000

function delay(milliseconds: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const timer = window.setTimeout(() => {
      signal.removeEventListener('abort', abort)
      resolve()
    }, milliseconds)
    function abort() {
      window.clearTimeout(timer)
      reject(new DOMException('Aborted', 'AbortError'))
    }
    if (signal.aborted) {
      abort()
      return
    }
    signal.addEventListener('abort', abort, { once: true })
  })
}

// followJob polls the persisted job until the worker records a terminal state.
async function followJob(id: string, token: string, signal: AbortSignal): Promise<Job> {
  const deadline = Date.now() + jobTimeoutMilliseconds
  for (;;) {
    const response = await fetch(`/api/v1/jobs/${encodeURIComponent(id)}`, {
      headers: { Authorization: `Bearer ${token}` },
      signal,
      cache: 'no-store',
    })
    if (!response.ok) throw new Error(await errorMessage(response))
    const job: Job = await response.json()
    if (job.status === 'succeeded' || job.status === 'failed') return job
    if (Date.now() >= deadline) {
      throw new Error('O job ainda está em processamento. Consulte o estado em instantes.')
    }
    await delay(jobPollMilliseconds, signal)
  }
}

async function errorMessage(response: Response): Promise<string> {
  let message = `Erro HTTP ${response.status}`
  try {
    const problem: { detail?: string } = await response.json()
    if (problem.detail) message = problem.detail
  } catch {
    // The server may not return a problem document.
  }
  return message
}

const defaultStatusInterval = 30
const statusLabels: Record<ClusterStatus['state'], string> = { online: 'Online', degraded: 'Degradado', offline: 'Offline' }

function ClusterStatusBadge({ cluster, token }: { cluster: string; token: string }) {
  const [status, setStatus] = useState<ClusterStatus | null>(null)
  const [error, setError] = useState('')

  // Polling instead of WebSocket: browsers cannot send an Authorization header on WebSocket handshakes.
  useEffect(() => {
    const controller = new AbortController()
    let timer: number | undefined
    setStatus(null)
    setError('')
    async function poll() {
      let seconds = defaultStatusInterval
      try {
        const response = await fetch(`/api/v1/clusters/${encodeURIComponent(cluster)}/status`, {
          headers: { Authorization: `Bearer ${token}` },
          signal: controller.signal,
          cache: 'no-store',
        })
        if (!response.ok) throw new Error(await errorMessage(response))
        const body: ClusterStatus = await response.json()
        setStatus(body)
        setError('')
        if (body.refreshIntervalSeconds > 0) seconds = body.refreshIntervalSeconds
      } catch (error) {
        if (controller.signal.aborted) return
        setError(error instanceof Error ? error.message : 'Não foi possível consultar o status.')
      }
      timer = window.setTimeout(poll, seconds * 1000)
    }
    poll()
    return () => { controller.abort(); window.clearTimeout(timer) }
  }, [cluster, token])

  if (error) return <p className="error" role="alert">Status do cluster indisponível: {error}</p>
  if (!status) return <p role="status">Verificando status do cluster...</p>
  return <p role="status" className={status.state === 'online' ? '' : 'error'}>
    <b>● {statusLabels[status.state]}</b>
    {status.nodes && ` — nodes prontos: ${status.nodes.ready}/${status.nodes.total}`}
    {` — latência ${status.latencyMs} ms — verificado às ${new Date(status.checkedAt).toLocaleTimeString()} (a cada ${status.refreshIntervalSeconds}s)`}
    {status.error && <><br />{status.error}</>}
  </p>
}

function CreateDeployment({ cluster, token, onCreated }: { cluster: string; token: string; onCreated: () => void }) {
  const [name, setName] = useState('nginx')
  const [namespace, setNamespace] = useState('default')
  const [image, setImage] = useState('nginx:stable')
  const [replicas, setReplicas] = useState('1')
  const [port, setPort] = useState('80')
  const [pending, setPending] = useState(false)
  const [message, setMessage] = useState('')
  const [error, setError] = useState('')
  const controllerRef = useRef<AbortController | null>(null)

  useEffect(() => () => controllerRef.current?.abort(), [])

  async function submit(event: FormEvent) {
    event.preventDefault()
    if (pending) return
    setPending(true)
    setError('')
    setMessage('')
    const controller = new AbortController()
    controllerRef.current = controller
    try {
      const response = await fetch(`/api/v1/clusters/${encodeURIComponent(cluster)}/deployments`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ name, namespace, image, replicas: Number(replicas), port: Number(port) }),
        signal: controller.signal,
      })
      if (!response.ok) throw new Error(await errorMessage(response))
      const job: Job = await response.json()
      setMessage(`Deployment ${name} enfileirado. Aguardando o worker...`)
      const finished = await followJob(job.id, token, controller.signal)
      if (finished.status !== 'succeeded') throw new Error(finished.error || 'O worker não conseguiu criar o deployment.')
      setMessage(`Deployment ${name} criado em ${namespace}.`)
      onCreated()
    } catch (error) {
      if (error instanceof DOMException && error.name === 'AbortError') return
      setError(error instanceof Error ? error.message : 'Não foi possível criar o deployment.')
    } finally {
      if (!controller.signal.aborted) setPending(false)
    }
  }

  return <section className="panel" aria-labelledby="create-deployment-heading">
    <h2 id="create-deployment-heading">Criar deployment</h2>
    <form className="controls" onSubmit={submit}>
      <label>Nome <input value={name} onChange={event => setName(event.target.value)} required maxLength={63} /></label>
      <label>Namespace <input value={namespace} onChange={event => setNamespace(event.target.value)} required /></label>
      <label>Imagem <input value={image} onChange={event => setImage(event.target.value)} required /></label>
      <label>Réplicas <input type="number" min="0" max="2147483647" step="1" value={replicas} onChange={event => setReplicas(event.target.value)} required /></label>
      <label>Porta do container <input type="number" min="1" max="65535" step="1" value={port} onChange={event => setPort(event.target.value)} required /></label>
      <button type="submit" disabled={pending}>{pending ? 'Criando...' : 'Criar deployment'}</button>
    </form>
    {message && <p role="status">{message}</p>}
    {error && <p className="error" role="alert">{error}</p>}
  </section>
}

function RoutesPanel({ cluster, token, namespace, refresh }: { cluster: string; token: string; namespace: string; refresh: number }) {
    const [routes, setRoutes] = useState<Result<Route[]>>({ loading: true, data: [], error: '' })
    const [reload, setReload] = useState(0)
    const [editing, setEditing] = useState(false)
    const [name, setName] = useState('')
    const [routeNamespace, setRouteNamespace] = useState(namespace || 'default')
    const [hostname, setHostname] = useState('')
    const [deployment, setDeployment] = useState('')
    const [servicePort, setServicePort] = useState('80')
    const [targetPort, setTargetPort] = useState('80')
    const [pending, setPending] = useState(false)
    const [message, setMessage] = useState('')
    const [error, setError] = useState('')
    const controllerRef = useRef<AbortController | null>(null)

    useEffect(() => () => controllerRef.current?.abort(), [])

    useEffect(() => {
      const controller = new AbortController()
      setRoutes({ loading: true, data: [], error: '' })
      const query = namespace ? `?namespace=${encodeURIComponent(namespace)}` : ''
      getItems<Route>(`/api/v1/clusters/${encodeURIComponent(cluster)}/routes${query}`, token, controller.signal)
        .then(data => setRoutes({ loading: false, data, error: '' }))
        .catch(error => { if (!controller.signal.aborted) setRoutes({ loading: false, data: [], error: error.message }) })
      return () => controller.abort()
    }, [cluster, token, namespace, refresh, reload])

    function reset() {
      setEditing(false)
      setName('')
      setRouteNamespace(namespace || 'default')
      setHostname('')
      setDeployment('')
      setServicePort('80')
      setTargetPort('80')
    }

    function edit(route: Route) {
      setEditing(true)
      setName(route.name)
      setRouteNamespace(route.namespace)
      setHostname(route.hostname)
      setDeployment(route.deployment)
      setServicePort(String(route.servicePort))
      setTargetPort(String(route.targetPort))
      setError('')
      setMessage('')
    }

    async function submit(event: FormEvent) {
      event.preventDefault()
      if (pending) return
      setPending(true)
      setError('')
      setMessage('')
      const controller = new AbortController()
      controllerRef.current = controller
      const base = `/api/v1/clusters/${encodeURIComponent(cluster)}`
      const path = editing ? `${base}/namespaces/${encodeURIComponent(routeNamespace)}/routes/${encodeURIComponent(name)}` : `${base}/routes`
      try {
        const response = await fetch(path, {
          method: editing ? 'PUT' : 'POST',
          headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
          body: JSON.stringify({ name, namespace: routeNamespace, hostname, deployment, servicePort: Number(servicePort), targetPort: Number(targetPort) }),
          signal: controller.signal,
        })
        if (!response.ok) throw new Error(await errorMessage(response))
        const job: Job = await response.json()
        setMessage('Rota enfileirada. Aguardando o worker...')
        const finished = await followJob(job.id, token, controller.signal)
        if (finished.status !== 'succeeded') throw new Error(finished.error || 'O worker não conseguiu salvar a rota.')
        setMessage('Rota aplicada ao Gateway. A aceitação pelo controlador ainda pode levar alguns instantes.')
        reset()
      } catch (error) {
        if (error instanceof DOMException && error.name === 'AbortError') return
        setError(error instanceof Error ? error.message : 'Não foi possível salvar a rota.')
      } finally {
        if (!controller.signal.aborted) {
          setReload(value => value + 1)
          setPending(false)
        }
      }
    }

    async function remove(route: Route) {
      if (pending || !window.confirm(`Excluir a rota ${route.namespace}/${route.name}? O Gateway e o Service serão preservados.`)) return
      setPending(true)
      setError('')
      setMessage('')
      const controller = new AbortController()
      controllerRef.current = controller
      try {
        const response = await fetch(`/api/v1/clusters/${encodeURIComponent(cluster)}/namespaces/${encodeURIComponent(route.namespace)}/routes/${encodeURIComponent(route.name)}`, {
          method: 'DELETE', headers: { Authorization: `Bearer ${token}` }, signal: controller.signal,
        })
        if (!response.ok) throw new Error(await errorMessage(response))
        const job: Job = await response.json()
        setMessage('Exclusão enfileirada. Aguardando o worker...')
        const finished = await followJob(job.id, token, controller.signal)
        if (finished.status !== 'succeeded') throw new Error(finished.error || 'O worker não conseguiu excluir a rota.')
        setMessage('Rota excluída. Gateway e Service foram preservados.')
        if (editing && name === route.name && routeNamespace === route.namespace) reset()
      } catch (error) {
        if (error instanceof DOMException && error.name === 'AbortError') return
        setError(error instanceof Error ? error.message : 'Não foi possível excluir a rota.')
      } finally {
        if (!controller.signal.aborted) {
          setReload(value => value + 1)
          setPending(false)
        }
      }
    }

    return <section className="panel" id="routes">
      <h2>Rotas HTTP (Envoy Gateway)</h2>
      <p>Cria um Service para o Deployment e uma HTTPRoute ligada ao Gateway compartilhado (um único endereço, roteado por hostname). HTTP não protege tráfego; configure TLS fora deste formulário. O link de teste usa o hostname na porta HTTP padrão e exige DNS e acesso externo configurados. Após falha ou timeout, confira os recursos antes de tentar novamente.</p>
      <form className="controls" onSubmit={submit}>
        <label>Nome da rota <input value={name} onChange={event => setName(event.target.value)} disabled={editing} required maxLength={63} /></label>
        <label>Namespace <input value={routeNamespace} onChange={event => setRouteNamespace(event.target.value)} disabled={editing} required /></label>
        <label>Hostname <input value={hostname} onChange={event => setHostname(event.target.value)} placeholder="app.example.com" required /></label>
        <label>Deployment <input value={deployment} onChange={event => setDeployment(event.target.value)} required /></label>
        <label>Porta do Service <input type="number" min="1" max="65535" step="1" value={servicePort} onChange={event => setServicePort(event.target.value)} required /></label>
        <label>Porta do container <input type="number" min="1" max="65535" step="1" value={targetPort} onChange={event => setTargetPort(event.target.value)} required /></label>
        <button type="submit" disabled={pending}>{pending ? 'Salvando...' : editing ? 'Salvar rota' : 'Criar rota'}</button>
        {editing && <button type="button" className="secondary" disabled={pending} onClick={reset}>Cancelar edição</button>}
      </form>
      {message && <p role="status">{message}</p>}
      {error && <p className="error" role="alert">{error}</p>}
      {routes.loading ? <p role="status">Carregando rotas...</p>
        : routes.error ? <p className="error" role="alert">{routes.error}</p>
        : routes.data.length === 0 ? <p className="empty">Nenhuma rota gerenciada encontrada.</p>
        : <div className="table-wrap"><table>
          <thead><tr><th>Rota</th><th>Hostname</th><th>Backend</th><th>Gateway / endereço</th><th>Condições</th><th>Ações</th></tr></thead>
          <tbody>{routes.data.map(route => <tr key={`${route.namespace}/${route.name}`}>
            <td>{route.namespace}/{route.name}</td><td>{route.hostname}</td>
            <td>{route.deployment} ({route.service}:{route.servicePort} → {route.targetPort})</td>
            <td>{route.gateway}<br />{route.addresses.join(', ') || 'Endereço ainda não disponível'}{route.addresses[0] && <><br /><code>curl -H 'Host: {route.hostname}' http://{route.addresses[0]}/</code></>}</td>
            <td>{route.conditions.length ? route.conditions.map(condition => `${condition.type}: ${condition.status} (${condition.reason})${(condition.observedGeneration ?? 0) < route.generation ? ' — desatualizada' : ''}`).join('; ') : 'Aguardando controlador'}</td>
            <td><div className="actions"><a className="route-link" href={`http://${route.hostname}/`} target="_blank" rel="noopener noreferrer" aria-label={`Testar ${route.hostname} via HTTP (abre em nova aba)`}>Testar HTTP</a><button type="button" className="secondary" disabled={pending} onClick={() => edit(route)}>Editar</button><button type="button" className="secondary" disabled={pending} onClick={() => remove(route)}>Excluir</button></div></td>
          </tr>)}</tbody>
        </table></div>}
    </section>
  }

function ResourcePanel({ kind, result }: { kind: ResourceKind; result: Result<Resource[]> }) {
  return <section className="panel" id={kind}>
    <h2>{resourceNames[kind]}</h2>
    {result.loading ? <p className="empty" role="status">Carregando...</p>
      : result.error ? <p className="error" role="alert">{result.error}</p>
      : result.data.length === 0 ? <p className="empty">Nenhum recurso encontrado.</p>
      : <div className="table-wrap"><table>
        <thead><tr><th>Nome</th><th>Namespace</th><th>{kind === 'pods' ? 'Status' : kind === 'services' ? 'Tipo / Cluster IP' : 'Réplicas prontas'}</th></tr></thead>
        <tbody>{result.data.map(item => <tr key={`${item.namespace}/${item.name}`}>
          <td>{item.name}</td><td>{item.namespace}</td>
          <td>{kind === 'pods' ? item.status || '—' : kind === 'services'
            ? `${item.type || '—'} / ${item.clusterIP || '—'}`
            : `${item.ready} / ${item.replicas}`}</td>
        </tr>)}</tbody>
      </table></div>}
  </section>
}

function App() {
  const [health, setHealth] = useState('verificando')
  const [tokenInput, setTokenInput] = useState('')
  const [token, setToken] = useState('')
  const [clusters, setClusters] = useState<Result<Cluster[]>>({ loading: false, data: [], error: '' })
  const [selected, setSelected] = useState('')
  const [namespaceOptions, setNamespaceOptions] = useState<Result<string[]>>({ loading: false, data: [], error: '' })
  const [namespaceInput, setNamespaceInput] = useState('')
  const [namespace, setNamespace] = useState('')
  const [refresh, setRefresh] = useState(0)
  const [resourceRefresh, setResourceRefresh] = useState(0)
  const [resources, setResources] = useState<Record<ResourceKind, Result<Resource[]>>>(() => emptyResources(false))

  useEffect(() => {
    const controller = new AbortController()
    fetch('/healthz', { signal: controller.signal }).then(r => {
      if (!r.ok) throw new Error('API offline')
      setHealth('online')
    }).catch(() => { if (!controller.signal.aborted) setHealth('offline') })
    return () => controller.abort()
  }, [])

  useEffect(() => {
    if (!token) return
    const controller = new AbortController()
    setClusters({ loading: true, data: [], error: '' })
    getItems<Cluster>('/api/v1/clusters', token, controller.signal).then(data => {
      setClusters({ loading: false, data, error: '' })
      setSelected(previous => data.some(cluster => cluster.id === previous) ? previous : data[0]?.id ?? '')
    }).catch(error => {
      if (!controller.signal.aborted) setClusters({ loading: false, data: [], error: error.message })
    })
    return () => controller.abort()
  }, [token, refresh])

  useEffect(() => {
    if (!token || !selected) {
      setNamespaceOptions({ loading: false, data: [], error: '' })
      return
    }
    const controller = new AbortController()
    setNamespaceOptions({ loading: true, data: [], error: '' })
    getItems<string>(`/api/v1/clusters/${encodeURIComponent(selected)}/namespaces`, token, controller.signal).then(data => {
      setNamespaceOptions({ loading: false, data, error: '' })
      setNamespaceInput(previous => data.includes(previous) ? previous : '')
      setNamespace(previous => data.includes(previous) ? previous : '')
    }).catch(error => {
      if (!controller.signal.aborted) setNamespaceOptions({ loading: false, data: [], error: error.message })
    })
    return () => controller.abort()
  }, [token, selected, refresh])

  useEffect(() => {
    if (!token || !selected) return
    const controller = new AbortController()
    setResources(emptyResources(true))
    for (const kind of resourceKinds) {
      const query = namespace ? `?namespace=${encodeURIComponent(namespace)}` : ''
      getItems<Resource>(`/api/v1/clusters/${encodeURIComponent(selected)}/${kind}${query}`, token, controller.signal)
        .then(data => setResources(previous => ({ ...previous, [kind]: { loading: false, data, error: '' } })))
        .catch(error => {
          if (!controller.signal.aborted) setResources(previous => ({ ...previous, [kind]: { loading: false, data: [], error: error.message } }))
        })
    }
    return () => controller.abort()
  }, [token, selected, namespace, refresh, resourceRefresh])

  function signIn(event: FormEvent) {
    event.preventDefault()
    setToken(tokenInput.trim())
    setTokenInput('')
  }

  function signOut() {
    setToken('')
    setSelected('')
    setClusters({ loading: false, data: [], error: '' })
    setResources(emptyResources(false))
    setNamespace('')
    setNamespaceInput('')
  }

  return <main>
    <aside><b>Vibe K8s</b><nav><a className="active" href="#clusters">Clusters</a><a href="#services">Services</a><a href="#deployments">Deployments</a><a href="#routes">Rotas HTTP</a><a href="#pods">Pods</a></nav></aside>
    <div className="content">
      <header><div><p>CONTROL PLANE</p><h1>Clusters e workloads</h1></div><span className="health">● API {health}</span></header>
      {!token ? <section className="panel">
        <h2>Acessar clusters</h2>
        <p>Informe seu token de acesso. Ele será mantido apenas nesta sessão da página.</p>
        <form className="controls" onSubmit={signIn}>
          <label>Token <input type="password" autoComplete="off" value={tokenInput} onChange={event => setTokenInput(event.target.value)} required /></label>
          <button type="submit">Entrar</button>
        </form>
      </section> : <>
        <section className="panel" id="clusters">
          <div className="panel-heading"><h2>Clusters</h2><div className="actions"><button type="button" onClick={() => setRefresh(value => value + 1)}>Atualizar</button><button type="button" className="secondary" onClick={signOut}>Sair</button></div></div>
          {clusters.loading ? <p role="status">Carregando clusters...</p>
            : clusters.error ? <p className="error" role="alert">{clusters.error}</p>
            : clusters.data.length === 0 ? <p className="empty">Nenhum cluster disponível para este usuário.</p>
            : <div className="controls">
              <label>Cluster <select value={selected} onChange={event => setSelected(event.target.value)}>
                {clusters.data.map(cluster => <option key={cluster.id} value={cluster.id}>{cluster.name}</option>)}
              </select></label>
              {selected && <ClusterStatusBadge key={selected} cluster={selected} token={token} />}
              <form className="controls" onSubmit={event => { event.preventDefault(); setNamespace(namespaceInput.trim()) }}>
                <label>Namespace <select value={namespaceInput} disabled={namespaceOptions.loading || !!namespaceOptions.error} onChange={event => setNamespaceInput(event.target.value)}>
                  <option value="">Todos</option>
                  {[...namespaceOptions.data].sort((left, right) => left.localeCompare(right)).map(value => <option key={value} value={value}>{value}</option>)}
                </select></label>
                <button type="submit">Filtrar</button>
                {namespaceOptions.loading && <span role="status">Carregando namespaces...</span>}
                {namespaceOptions.error && <span className="error" role="alert">{namespaceOptions.error}</span>}
              </form>
            </div>}
        </section>
        {!clusters.loading && !clusters.error && selected && <>
          <CreateDeployment key={`deployment:${selected}`} cluster={selected} token={token} onCreated={() => setResourceRefresh(value => value + 1)} />
          <RoutesPanel key={`route:${selected}`} cluster={selected} token={token} namespace={namespace} refresh={refresh} />
          {resourceKinds.map(kind => <ResourcePanel key={kind} kind={kind} result={resources[kind]} />)}
        </>}
      </>}
    </div>
  </main>
}

createRoot(document.getElementById('root')!).render(<React.StrictMode><App /></React.StrictMode>)
