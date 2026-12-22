import { createServer } from 'node:http';
/**
 * Loopback-only operational health: 200 when RUNNING and, in durable mode, the writer lease
 * is held; otherwise 503. Counters and states only;
 * no credentials, cookies, uniqueIds or coordinates. Binding the port also prevents a second
 * bridge instance from starting on the same host while it is enabled.
 */
export async function startHealthServer(bridge, port, persistence, { diagnostic = persistence === undefined } = {}) {
    const server = createServer((request, response) => {
        if (request.method !== 'GET' || request.url !== '/health') {
            response.writeHead(404).end();
            return;
        }
        const health = bridge.health();
        const persistenceHealth = persistence?.health();
        const ready = health.state === 'RUNNING' && (persistenceHealth?.leaseHeld ?? true) && (persistenceHealth?.recoveryReady ?? true);
        response.writeHead(ready ? 200 : 503, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' })
            .end(JSON.stringify({ ...health, mode: diagnostic ? 'diagnostic' : 'durable', ...(persistenceHealth === undefined ? {} : { persistence: persistenceHealth }) }));
    });
    await new Promise((resolve, reject) => {
        server.once('error', reject);
        server.listen(port, '127.0.0.1', () => { server.off('error', reject); resolve(); });
    });
    return server;
}
