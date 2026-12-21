import 'dotenv/config';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { TrackingContextService } from './services/tracking-context-service.js';
import { TransitService } from './services/transit-service.js';
import { configuredAdminInvalidator } from './tracking/admin-invalidator.js';
import { loadBridgeConfig } from './tracking/bridge-config.js';
import { startHealthServer } from './tracking/bridge-health.js';
import { TraccarClient } from './tracking/traccar-client.js';
import { TrackingBridge } from './tracking/tracking-bridge.js';
import { TrackingLeaseService } from './tracking/tracking-lease.js';
import { TrackingPersistence } from './tracking/tracking-persistence.js';
import { TrackingStateWriter } from './tracking/tracking-state-writer.js';
// Persistent Tracking Bridge entry point. Runs beside Traccar; never imported by the Fastify/serverless API.
function log(message, fields = {}) {
    process.stdout.write(`${JSON.stringify({ time: new Date().toISOString(), component: 'tracking-bridge', message, ...fields })}\n`);
}
async function main() {
    const args = process.argv.slice(2);
    if (args.length > 1 || (args.length === 1 && args[0] !== '--diagnostic'))
        throw new Error('Usage: node src/bridge.js [--diagnostic]');
    const diagnostic = args.length === 1;
    const config = loadBridgeConfig(process.env, { diagnostic });
    // The short combine window is only useful for the SQL writer.
    if (config.persistence === null) config.positionWindowMs = 0;
    // Diagnostic mode logs summaries only, never coordinates or device identities.
    let sink = (batch) => log('Telemetry accepted', {
        devices: batch.devices.length, positions: batch.positions.length, events: batch.events.length,
    });
    let pool;
    let persistence;
    const adminInvalidator = config.persistence === null ? undefined : configuredAdminInvalidator(process.env, log);
    if (config.persistence !== null) {
        pool = new pg.Pool({
            connectionString: config.persistence.databaseUrl,
            ssl: config.persistence.databaseSsl ? { rejectUnauthorized: true } : false,
            max: Math.max(4, config.writeLanes + 2),
            connectionTimeoutMillis: 5_000,
            application_name: 'valryde-tracking-bridge',
            options: `-c search_path=${config.persistence.databaseSchema},public`,
        });
        const writer = new TrackingStateWriter(pool, new TrackingContextService(new TransitService(pool)));
        persistence = new TrackingPersistence(writer, new TrackingLeaseService(pool), {
            ownerId: randomUUID(), log, lanes: config.writeLanes, phase: () => bridge.state,
            onMaterializedChange: () => adminInvalidator?.notify(),
        });
        sink = persistence.sink;
    }
    const bridge = new TrackingBridge(config, { client: new TraccarClient(config.traccar), log, sink });
    let health;
    try {
        if (persistence !== undefined) {
            try {
                const result = await pool.query({ text: "SELECT deployment_key FROM tracking_bridge_leases WHERE deployment_key = 'primary'", query_timeout: 5_000 });
                if (result.rowCount !== 1) throw new Error();
            } catch { throw new Error('Cannot verify VALRYDE Postgres or the tracking schema; check the database URL, migrations and bridge permissions'); }
            if (!await persistence.start()) throw new Error('VALRYDE database writer lease is unavailable; check bridge permissions or another active writer');
        }
        if (config.healthPort !== 0) health = await startHealthServer(bridge, config.healthPort, persistence, { diagnostic });
    } catch (error) {
        await persistence?.stop();
        await pool?.end();
        throw error;
    }
    let stopping = false;
    const shutdown = async (signal) => {
        if (stopping)
            return;
        stopping = true;
        log('Shutting down', { signal });
        const drained = await Promise.race([
            bridge.stop().then(async () => { await persistence?.stop(); await pool?.end(); return true; }),
            delay(config.shutdownTimeoutMs, false),
        ]);
        adminInvalidator?.close();
        health?.close();
        if (!drained)
            log('Shutdown deadline exceeded; exiting with in-flight work abandoned');
        process.exit(drained ? 0 : 1);
    };
    process.once('SIGINT', () => void shutdown('SIGINT'));
    process.once('SIGTERM', () => void shutdown('SIGTERM'));
    bridge.start();
    log('Tracking bridge started', { mode: diagnostic ? 'diagnostic' : 'durable', socketUrl: config.socketUrl, healthPort: config.healthPort || null });
}
main().catch((error) => {
    const message = error instanceof Error ? error.message : 'Unknown startup error';
    process.stderr.write(`Valryde Tracking Bridge failed to start: ${message}\n`);
    process.exitCode = 1;
});
