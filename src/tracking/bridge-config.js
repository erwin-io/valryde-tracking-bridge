import { bounded, loadTraccarConfig } from './traccar-config.js';
// Operational settings only; these are not route-compliance or commuter-availability thresholds.
export function loadBridgeConfig(source = process.env, { diagnostic = false } = {}) {
    const persistence = diagnostic ? null : loadPersistenceConfig(source);
    const traccar = loadTraccarConfig(source);
    const config = {
        traccar,
        socketUrl: `${traccar.baseUrl.replace(/^http/, 'ws')}/api/socket`,
        healthPort: bounded(source, 'BRIDGE_HEALTH_PORT', diagnostic ? 0 : 8091, 0, 65_535),
        connectTimeoutMs: bounded(source, 'BRIDGE_CONNECT_TIMEOUT_MS', 5_000, 100, 60_000),
        silenceTimeoutMs: bounded(source, 'BRIDGE_SILENCE_TIMEOUT_MS', 120_000, 1_000, 600_000),
        reconnectBaseMs: bounded(source, 'BRIDGE_RECONNECT_BASE_MS', 1_000, 1, 60_000),
        reconnectMaxMs: bounded(source, 'BRIDGE_RECONNECT_MAX_MS', 30_000, 1, 600_000),
        stableResetMs: bounded(source, 'BRIDGE_STABLE_RESET_MS', 60_000, 0, 3_600_000),
        shutdownTimeoutMs: bounded(source, 'BRIDGE_SHUTDOWN_TIMEOUT_MS', 10_000, 100, 120_000),
        maxFrameBytes: bounded(source, 'BRIDGE_MAX_FRAME_BYTES', 1_048_576, 1_024, 16_777_216),
        maxFrameItems: bounded(source, 'BRIDGE_MAX_FRAME_ITEMS', 1_000, 1, 100_000),
        maxQueuedFrames: bounded(source, 'BRIDGE_MAX_QUEUED_FRAMES', 1_000, 1, 100_000),
        writeLanes: bounded(source, 'BRIDGE_WRITE_LANES', 1, 1, 4),
        positionWindowMs: bounded(source, 'BRIDGE_POSITION_WINDOW_MS', 0, 0, 50),
        futureToleranceMs: bounded(source, 'BRIDGE_FUTURE_TOLERANCE_MS', 5_000, 0, 60_000),
    };
    if (config.reconnectMaxMs < config.reconnectBaseMs)
        throw new Error('Bridge reconnect maximum must cover base delay');
    return { ...config, persistence };
}
function loadPersistenceConfig(source) {
    // Refuse old configurations rather than silently turning a former log-only service into a writer.
    if (source.TRACKING_PERSISTENCE_ENABLED !== undefined || source.TRACKING_DATABASE_URL !== undefined)
        throw new Error('Remove TRACKING_PERSISTENCE_ENABLED and rename TRACKING_DATABASE_URL to VALRYDE_DATABASE_URL; use npm run start:diagnostic for log-only');
    const databaseUrl = source.VALRYDE_DATABASE_URL?.trim() ?? '';
    if (!databaseUrl) throw new Error('VALRYDE_DATABASE_URL is required; use npm run start:diagnostic for log-only');
    try {
        const parsed = new URL(databaseUrl);
        if (!['postgres:', 'postgresql:'].includes(parsed.protocol) || !parsed.hostname || parsed.pathname.length < 2)
            throw new Error();
    } catch { throw new Error('VALRYDE_DATABASE_URL must be a PostgreSQL URL with a host and database'); }
    const databaseSchema = source.DATABASE_SCHEMA ?? 'dbo';
    if (!/^[a-z_][a-z0-9_]*$/.test(databaseSchema))
        throw new Error('DATABASE_SCHEMA must be a lowercase PostgreSQL identifier');
    return { databaseUrl, databaseSchema, databaseSsl: source.DATABASE_SSL === 'true' };
}
