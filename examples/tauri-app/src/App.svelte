<script>
  import { onMount } from 'svelte'
  import {
    listServices,
    onServiceLog,
    onServiceStatus,
    startService,
    stopService
  } from 'tauri-plugin-background'

  let services = $state([])
  let logs = $state([])
  let unlisteners = []

  async function refresh() {
    services = await listServices()
  }

  async function start(id) {
    await startService(id)
    await refresh()
  }

  async function stop(id) {
    await stopService(id)
    await refresh()
  }

  onMount(() => {
    refresh()

    const setup = async () => {
      unlisteners.push(await onServiceStatus(() => refresh()))
      unlisteners.push(
        await onServiceLog((payload) => {
          if ('line' in payload) {
            logs = [...logs.slice(-199), payload.line]
          }
        })
      )
    }
    setup()

    return () => {
      for (const unlisten of unlisteners) unlisten()
    }
  })
</script>

<main class="container">
  <h1>tauri-plugin-background</h1>
  <p>
    This demo registers a code-defined <code>heartbeat</code> task with
    <code>autoStart: true</code>. The supervisor starts it on
    <code>RunEvent::Ready</code>.
  </p>

  <div class="row">
    <button onclick={refresh}>Refresh</button>
  </div>

  <ul class="services">
    {#each services as service (service.id)}
      <li>
        <div>
          <strong>{service.name}</strong>
          <code>{service.id}</code>
          <span class="phase {service.phase}">{service.phase}</span>
          <span class="health">{service.health}</span>
        </div>
        <div class="row">
          <button onclick={() => start(service.id)}>Start</button>
          <button onclick={() => stop(service.id)}>Stop</button>
        </div>
      </li>
    {/each}
  </ul>

  <h2>Logs</h2>
  <pre>{logs.join('\n')}</pre>
</main>

<style>
  .container {
    max-width: 720px;
    margin: 0 auto;
    padding: 2rem;
    font-family: system-ui, sans-serif;
  }

  .row {
    display: flex;
    gap: 0.5rem;
    margin: 0.5rem 0;
  }

  .services {
    list-style: none;
    padding: 0;
  }

  .services li {
    border: 1px solid #ddd;
    border-radius: 8px;
    padding: 0.75rem;
    margin-bottom: 0.75rem;
  }

  code {
    margin: 0 0.5rem;
    color: #555;
  }

  .phase,
  .health {
    display: inline-block;
    margin-left: 0.5rem;
    padding: 0.1rem 0.4rem;
    border-radius: 4px;
    background: #eee;
    font-size: 0.85rem;
  }

  pre {
    background: #111;
    color: #eee;
    padding: 1rem;
    border-radius: 8px;
    min-height: 8rem;
    overflow: auto;
  }
</style>
