import 'dotenv/config';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { createClient } from 'redis';
import { createLiveProjection, validateRedisUrl } from './tracking/live-projection.js';
import { TrackingContextService } from './services/tracking-context-service.js';
import { TransitService } from './services/transit-service.js';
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
    const adaptiveTest=process.env.BRIDGE_ADAPTIVE_TEST_ONLY==='yes';
    const adaptiveRuntime=config.checkpointMode==='adaptive';
    const adaptive=adaptiveTest||adaptiveRuntime;
    const redisUrl=process.env.BRIDGE_REDIS_URL?.trim();
    if (adaptiveTest) {
        const db=new URL(config.persistence?.databaseUrl??'http://invalid'), provider=new URL(config.traccar.baseUrl), cache=new URL(redisUrl??'http://invalid');
        if(process.env.NODE_ENV!=='test'||db.hostname!=='127.0.0.1'||db.pathname!=='/valryde_test'||
          provider.hostname!=='127.0.0.1'||cache.hostname!=='127.0.0.1'||!redisUrl||adaptiveRuntime)
            throw new Error('Adaptive checkpoint candidate is restricted to disposable loopback tests');
    }
    // The short combine window is only useful for the SQL writer.
    if (config.persistence === null) config.positionWindowMs = 0;
    // Diagnostic mode logs summaries only, never coordinates or device identities.
    let sink = (batch) => log('Telemetry accepted', {
        devices: batch.devices.length, positions: batch.positions.length, events: batch.events.length,
    });
    let pool;
    let persistence;
    let liveClient;
    const traccarClient=new TraccarClient(config.traccar);
    if (config.persistence !== null) {
        pool = new pg.Pool({
            connectionString: config.persistence.databaseUrl,
            ssl: config.persistence.databaseSsl ? { rejectUnauthorized: true } : false,
            max: Math.max(4, config.writeLanes + 2),
            connectionTimeoutMillis: 5_000,
            application_name: 'valryde-tracking-bridge',
            options: `-c search_path=${config.persistence.databaseSchema},public`,
        });
        if (redisUrl) {
            liveClient=createClient({url:validateRedisUrl(redisUrl),disableOfflineQueue:true,
                socket:{connectTimeout:2000,reconnectStrategy:retries=>Math.min(1000*2**Math.min(retries,4),16000)}});
            liveClient.on('error',()=>log('Optional live projection unavailable'));
            if(adaptive) {
                try {
                    await Promise.race([liveClient.connect(),delay(5000,undefined,{ref:false}).then(()=>{throw new Error('Redis unavailable');})]);
                    if(!liveClient.isReady) throw new Error('Redis unavailable');
                } catch {
                    liveClient.destroy();
                    await pool.end();
                    throw new Error('Adaptive checkpoints require a ready Redis connection at startup');
                }
            } else void liveClient.connect().catch(()=>log('Optional live projection connection failed'));
        }
        const writer = new TrackingStateWriter(pool, new TrackingContextService(new TransitService(pool)),
            liveClient ? {afterCommit:createLiveProjection(liveClient),projectionFailure:()=>log('Optional live projection publish failed'),adaptiveCheckpoint:adaptive} : {});
        persistence = new TrackingPersistence(writer, new TrackingLeaseService(pool), {
            ownerId: randomUUID(), log, lanes: config.writeLanes, phase: () => bridge.state, checkpointMode: adaptive ? 'adaptive' : 'every-fix',
            ...(adaptive ? {recoverAdaptive:async (recovery,device)=>{
                const [history,events]=await Promise.all([traccarClient.history(device.id,recovery.range),
                    traccarClient.events(device.id,recovery.range)]);
                return {history,allowHistoricalEvents:true,providerEvents:events.filter(event=>Date.parse(event.eventTime)>Date.parse(recovery.anchorAt))};
            }}:{})
        });
        sink = persistence.sink;
    }
    const bridge = new TrackingBridge(config, { client: traccarClient, log, sink });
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
        liveClient?.destroy();
        throw error;
    }
    let stopping = false;
    const shutdown = async (signal) => {
        if (stopping)
            return;
        stopping = true;
        log('Shutting down', { signal });
        const drained = await Promise.race([
            bridge.stop().then(async () => { await persistence?.stop(); await pool?.end(); liveClient?.destroy(); return true; }),
            delay(config.shutdownTimeoutMs, false),
        ]);
        health?.close();
        if (!drained)
            log('Shutdown deadline exceeded; exiting with in-flight work abandoned');
        process.exit(drained ? 0 : 1);
    };
    process.once('SIGINT', () => void shutdown('SIGINT'));
    process.once('SIGTERM', () => void shutdown('SIGTERM'));
    bridge.start();
    log('Tracking bridge started', { mode: diagnostic ? 'diagnostic' : 'durable', socketUrl: config.socketUrl, healthPort: config.healthPort || null, checkpointMode: diagnostic ? null : adaptive ? 'adaptive' : 'every-fix' });
}
main().catch((error) => {
    const message = error instanceof Error ? error.message : 'Unknown startup error';
    process.stderr.write(`Valryde Tracking Bridge failed to start: ${message}\n`);
    process.exitCode = 1;
});
