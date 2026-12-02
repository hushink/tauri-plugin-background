import { invoke } from '@tauri-apps/api/core'
import { listen, type UnlistenFn } from '@tauri-apps/api/event'

import type {
  CommandResult,
  ConfigReloadPayload,
  ExitPayload,
  HealthPayload,
  HealthStatus,
  LogBatchPayload,
  LogStream,
  ReadinessPayload,
  RestartPayload,
  ServiceAuditEntry,
  ServiceConfig,
  ServiceControlState,
  ServiceId,
  ServiceLog,
  ServiceMetrics,
  ServiceSnapshot,
  SharedServiceEndpoint,
  StartOutcome,
  StatusPayload,
  StopAllResult,
  StopOutcome
} from './src/bindings'

export type * from './src/bindings'

const PLUGIN = 'plugin:background'

export async function startService(id: ServiceId): Promise<CommandResult<StartOutcome>> {
  return invoke<CommandResult<StartOutcome>>(`${PLUGIN}|start`, { id })
}

export async function stopService(id: ServiceId): Promise<CommandResult<StopOutcome>> {
  return invoke<CommandResult<StopOutcome>>(`${PLUGIN}|stop`, { id })
}

export async function restartService(id: ServiceId): Promise<CommandResult<StartOutcome>> {
  return invoke<CommandResult<StartOutcome>>(`${PLUGIN}|restart`, { id })
}

export async function killService(id: ServiceId): Promise<CommandResult<StopOutcome>> {
  return invoke<CommandResult<StopOutcome>>(`${PLUGIN}|kill`, { id })
}

export async function getServiceStatus(id: ServiceId): Promise<ServiceSnapshot> {
  return invoke<ServiceSnapshot>(`${PLUGIN}|status`, { id })
}

/**
 * Returns the current readiness status. Without a dedicated readiness probe
 * this mirrors the liveness health.
 */
export async function getServiceReadiness(id: ServiceId): Promise<HealthStatus> {
  return invoke<HealthStatus>(`${PLUGIN}|readiness`, { id })
}

export async function listServices(): Promise<ServiceSnapshot[]> {
  return invoke<ServiceSnapshot[]>(`${PLUGIN}|list`)
}

export async function stopAllServices(): Promise<StopAllResult[]> {
  return invoke<StopAllResult[]>(`${PLUGIN}|stop_all`)
}

export async function createService(
  id: ServiceId,
  kind: string,
  config: unknown = {}
): Promise<ServiceSnapshot> {
  return invoke<ServiceSnapshot>(`${PLUGIN}|create`, { id, kind, config })
}

export async function removeService(id: ServiceId): Promise<void> {
  return invoke<void>(`${PLUGIN}|remove`, { id })
}

/**
 * Returns retained log lines, oldest first. `limit` selects the newest N.
 * `after` is an exclusive millisecond cursor; when set, returns the oldest
 * lines newer than the cursor.
 *
 * Timestamps are strictly increasing per service, so advancing `after` to the
 * last returned timestamp never skips lines that share a millisecond.
 */
export async function getServiceLogs(
  id: ServiceId,
  limit?: number,
  after?: number
): Promise<ServiceLog[]> {
  return invoke<ServiceLog[]>(`${PLUGIN}|logs`, { id, limit, after })
}

/** Clears the in-memory log history for one service. */
export async function clearServiceLogs(id: ServiceId): Promise<void> {
  return invoke<void>(`${PLUGIN}|clear_logs`, { id })
}

/** Returns lifecycle and runtime CPU/memory metrics for one service. */
export async function getServiceMetrics(id: ServiceId): Promise<ServiceMetrics> {
  return invoke<ServiceMetrics>(`${PLUGIN}|metrics`, { id })
}

/** Returns audit history (status/health/restart/exit), oldest first. */
export async function getServiceHistory(
  id: ServiceId,
  limit?: number
): Promise<ServiceAuditEntry[]> {
  return invoke<ServiceAuditEntry[]>(`${PLUGIN}|history`, { id, limit })
}

/** Clears the in-memory audit history for one service. */
export async function clearServiceHistory(id: ServiceId): Promise<void> {
  return invoke<void>(`${PLUGIN}|clear_history`, { id })
}

export async function getServiceState(id: ServiceId): Promise<ServiceControlState> {
  return invoke<ServiceControlState>(`${PLUGIN}|state`, { id })
}

export async function getServiceStates(): Promise<ServiceControlState[]> {
  return invoke<ServiceControlState[]>(`${PLUGIN}|states`)
}

/** Disables a service: persists the flag and blocks start/restart. */
export async function disableService(id: ServiceId): Promise<ServiceControlState> {
  return invoke<ServiceControlState>(`${PLUGIN}|disable`, { id })
}

/** Enables a disabled service without starting it. */
export async function enableService(id: ServiceId): Promise<ServiceControlState> {
  return invoke<ServiceControlState>(`${PLUGIN}|enable`, { id })
}

/** Lists services exposed for cross-process discovery. */
export async function getSharedServices(): Promise<SharedServiceEndpoint[]> {
  return invoke<SharedServiceEndpoint[]>(`${PLUGIN}|shared_services`)
}

/** Resolves one shared-service alias, or null if it is not registered. */
export async function resolveSharedService(
  name: string
): Promise<SharedServiceEndpoint | null> {
  return invoke<SharedServiceEndpoint | null>(`${PLUGIN}|shared_service`, { name })
}

/**
 * Replaces an existing service from a registered factory. A running service is
 * stopped before the new definition is started. Requires `background:allow-reload`.
 */
export async function reloadService(
  id: ServiceId,
  kind: string,
  config: unknown = {}
): Promise<ServiceSnapshot> {
  return invoke<ServiceSnapshot>(`${PLUGIN}|reload`, { id, kind, config })
}

/**
 * Replaces a service from a full `ServiceConfig`, including preflight, health,
 * restart, shutdown, and `dependsOn`. Requires `background:allow-reload-config`.
 */
export async function reloadServiceConfig(
  service: ServiceConfig
): Promise<ServiceSnapshot> {
  return invoke<ServiceSnapshot>(`${PLUGIN}|reload_config`, { service })
}

export type LogEventPayload =
  | {
      id: ServiceId
      stream: LogStream
      line: string
      timestamp: number
    }
  | {
      id: ServiceId
      dropped: number
      timestamp: number
    }

export function onServiceStatus(
  handler: (payload: StatusPayload) => void
): Promise<UnlistenFn> {
  return listen<StatusPayload>('background://status', (event) => handler(event.payload))
}

export function onServiceHealth(
  handler: (payload: HealthPayload) => void
): Promise<UnlistenFn> {
  return listen<HealthPayload>('background://health', (event) => handler(event.payload))
}

/** Emitted when a service's readiness status changes. */
export function onServiceReadiness(
  handler: (payload: ReadinessPayload) => void
): Promise<UnlistenFn> {
  return listen<ReadinessPayload>('background://readiness', (event) =>
    handler(event.payload)
  )
}

export function onServiceLog(
  handler: (payload: LogEventPayload) => void
): Promise<UnlistenFn> {
  return listen<LogEventPayload>('background://log', (event) => handler(event.payload))
}

/**
 * Receives coalesced log lines when `logBatchMs` is greater than zero.
 * Batches are flushed at `logBatchMs`, at `logBatchMax` lines, or on shutdown.
 * `dropped` reports lines the bounded channel could not deliver.
 */
export function onServiceLogBatch(
  handler: (payload: LogBatchPayload) => void
): Promise<UnlistenFn> {
  return listen<LogBatchPayload>('background://log-batch', (event) => handler(event.payload))
}

export function onServiceRestart(
  handler: (payload: RestartPayload) => void
): Promise<UnlistenFn> {
  return listen<RestartPayload>('background://restart', (event) => handler(event.payload))
}

export function onServiceExit(
  handler: (payload: ExitPayload) => void
): Promise<UnlistenFn> {
  return listen<ExitPayload>('background://exit', (event) => handler(event.payload))
}

/** Emitted after each watched config-file apply attempt. */
export function onConfigReload(
  handler: (payload: ConfigReloadPayload) => void
): Promise<UnlistenFn> {
  return listen<ConfigReloadPayload>('background://config', (event) =>
    handler(event.payload)
  )
}
