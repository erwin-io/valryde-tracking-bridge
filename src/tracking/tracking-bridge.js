import { setTimeout as delay } from 'node:timers/promises';
import { normalizePosition, TelemetryGate } from './telemetry.js';
import { parseDevice, parseEvent, parsePosition, TraccarError, } from './traccar-client.js';
const counterNames = [
    'framesReceived', 'keepalives', 'invalidItems', 'unknownDevice', 'positionsAccepted',
    'positionsInvalid', 'positionsFuture', 'positionsDuplicate', 'positionsOutOfOrder', 'eventsAccepted', 'eventsDuplicate',
];
const verdictCounter = {
    INVALID: 'positionsInvalid', FUTURE: 'positionsFuture', DUPLICATE: 'positionsDuplicate', OUT_OF_ORDER: 'positionsOutOfOrder',
};
const EVENT_MEMORY = 10_000;
class FrameError extends Error {
}
export class TrackingBridge {
    #config;
    #client;
    #sink;
    #socket;
    #log;
    #now;
    #random;
    #sleep;
    #gate;
    #registry = new Map();
    #seenEvents = new Set();
    #abort;
    #loop;
    #state = 'STOPPED';
    #stateSince;
    #runningSince;
    #lastMessageAt;
    #lastPositionAt;
    #lastError;
    #reconnects = 0;
    #failures = 0;
    #counters = Object.fromEntries(counterNames.map((name) => [name, 0]));
    constructor(config, dependencies) {
        this.#config = config;
        this.#client = dependencies.client;
        this.#sink = dependencies.sink ?? (() => undefined);
        // Node 22 built-in WebSocket: cookie travels in upgrade headers, never in the URL; no Origin is sent.
        this.#socket = dependencies.socket ?? ((url, cookie) => new WebSocket(url, { headers: { Cookie: cookie } }));
        this.#log = dependencies.log ?? (() => undefined);
        this.#now = dependencies.now ?? Date.now;
        this.#random = dependencies.random ?? Math.random;
        this.#sleep = dependencies.sleep ?? ((ms, signal) => delay(ms, undefined, { signal }));
        this.#gate = new TelemetryGate(config.futureToleranceMs);
        this.#stateSince = this.#now();
    }
    get state() { return this.#state; }
    start() {
        if (this.#loop !== undefined)
            throw new Error('Tracking bridge already started');
        this.#abort = new AbortController();
        this.#loop = this.#run(this.#abort.signal);
    }
    /** Idempotent. Resolves after the socket is closed and in-flight sink work has drained. */
    async stop() {
        if (this.#loop === undefined || this.#abort === undefined)
            return;
        if (!this.#abort.signal.aborted) {
            this.#setState('STOPPING');
            this.#abort.abort();
        }
        await this.#loop;
    }
    health() {
        const iso = (ms) => ms === undefined ? null : new Date(ms).toISOString();
        return {
            state: this.#state,
            stateSince: iso(this.#stateSince),
            runningSince: iso(this.#runningSince),
            lastMessageAt: iso(this.#lastMessageAt),
            lastAcceptedPositionAt: iso(this.#lastPositionAt),
            lastError: this.#lastError ?? null,
            reconnects: this.#reconnects,
            consecutiveFailures: this.#failures,
            knownDevices: this.#registry.size,
            counters: { ...this.#counters },
        };
    }
    async #run(signal) {
        while (!signal.aborted) {
            this.#runningSince = undefined;
            let reason;
            try {
                reason = await this.#connectOnce(signal);
            }
            catch (error) {
                reason = reasonOf(error);
            }
            if (signal.aborted)
                break;
            // Only a connection that stayed up resets the budget; short flapping connections keep backing off.
            if (this.#runningSince !== undefined && this.#now() - this.#runningSince >= this.#config.stableResetMs)
                this.#failures = 0;
            const wait = this.#backoff(this.#failures);
            this.#failures++;
            this.#reconnects++;
            this.#lastError = reason;
            this.#setState('BACKOFF');
            this.#log('Traccar connection ended; reconnecting', { reason, retryInMs: wait, consecutiveFailures: this.#failures });
            try {
                await this.#sleep(wait, signal);
            }
            catch {
                break;
            }
        }
        this.#runningSince = undefined;
        this.#setState('STOPPED');
    }
    #backoff(failures) {
        const cap = Math.min(this.#config.reconnectMaxMs, this.#config.reconnectBaseMs * 2 ** Math.min(failures, 30));
        return Math.floor(cap * (0.5 + this.#random() * 0.5));
    }
    async #connectOnce(signal) {
        this.#setState('AUTHENTICATING');
        const cookie = await this.#client.sessionCookie();
        if (signal.aborted)
            return 'STOPPED';
        this.#setState('CONNECTING');
        const socket = this.#socket(this.#config.socketUrl, cookie);
        return new Promise((resolve) => {
            let ended = false;
            let pending = 0;
            let positionTimer;
            let ordinary = [];
            const devicesInWindow = new Set();
            let chain = Promise.resolve();
            const lanes=this.#config.writeLanes??1;
            const independent=new Map(),waiting=[];
            let active=0;
            async function withSlot(work){
                if(active>=lanes)await new Promise(resolve=>waiting.push(resolve));
                else active++;
                try{if(!ended)await work();}
                finally{const next=waiting.shift();if(next)next();else active--;}
            }
            let timer = setTimeout(() => end('CONNECT_TIMEOUT'), this.#config.connectTimeoutMs);
            const onAbort = () => end('STOPPED');
            const end = (reason) => {
                if (ended)
                    return;
                ended = true;
                clearTimeout(timer);
                clearTimeout(positionTimer);
                ordinary = [];
                devicesInWindow.clear();
                signal.removeEventListener('abort', onAbort);
                // Detach first so late callbacks from this replaced socket are ignored.
                socket.onopen = socket.onmessage = socket.onclose = socket.onerror = null;
                try {
                    socket.close();
                }
                catch { /* already closed */ }
                // Native WebSocket hides the handshake status, so any failure may be an expired session.
                this.#client.invalidateSession(cookie);
                resolve(Promise.all([chain,...independent.values()]).then(() => reason));
            };
            const enqueue = (task) => {
                chain = Promise.all([chain,...independent.values()]).then(async () => { if (!ended)
                    await task(); }).catch((error) => end(reasonOf(error)));
            };
            const dispatch = (frame, count = 1) => {
                // A single-device status or fix can overlap only other tracker
                // identities. Reconciliation, events, invalid/multi-item frames
                // and batches remain barriers. Each device retains arrival order.
                const id=frame.invalidItems===0&&frame.events.length===0&&frame.devices.length+frame.positions.length===1
                    ? frame.devices[0]?.id??(frame.positions[0]?.valid===true?frame.positions[0].deviceId:undefined):undefined;
                if(lanes>1&&this.#state==='RUNNING'&&id!==undefined){
                    const run=Promise.all([chain,independent.get(id)]).then(()=>withSlot(()=>this.#process(frame)))
                        .catch(error=>end(reasonOf(error))).finally(()=>{
                            pending-=count;
                            if(independent.get(id)===run)independent.delete(id);
                        });
                    independent.set(id,run);
                    return;
                }
                enqueue(async () => {
                    try { await this.#process(frame); }
                    finally { pending -= count; }
                });
            };
            const flush = () => {
                clearTimeout(positionTimer);
                positionTimer = undefined;
                if (ordinary.length === 0 || ended) return;
                const positions = ordinary;
                ordinary = [];
                devicesInWindow.clear();
                dispatch({ devices: [], events: [], positions, invalidItems: 0 }, positions.length);
            };
            signal.addEventListener('abort', onAbort, { once: true });
            socket.onopen = () => {
                if (ended)
                    return;
                clearTimeout(timer);
                timer = setTimeout(() => end('SILENCE_TIMEOUT'), this.#config.silenceTimeoutMs);
                this.#setState('RECONCILING');
                // Socket frames queue behind REST reconciliation so they are applied in arrival order afterwards.
                enqueue(async () => {
                    await this.#reconcile();
                    if (ended)
                        return;
                    this.#runningSince = this.#now();
                    this.#setState('RUNNING');
                });
            };
            socket.onmessage = (event) => {
                if (ended)
                    return;
                timer.refresh();
                this.#lastMessageAt = this.#now();
                this.#counters.framesReceived++;
                let frame;
                try {
                    frame = this.#parseFrame(event.data);
                }
                catch {
                    end('INVALID_FRAME');
                    return;
                }
                if (frame === undefined) {
                    this.#counters.keepalives++;
                    return;
                }
                if (++pending > this.#config.maxQueuedFrames) {
                    end('QUEUE_OVERFLOW');
                    return;
                }
                const point = frame.positions[0];
                const windowMs = this.#config.positionWindowMs ?? 0;
                // Only combine single valid positions from distinct devices. Status, events,
                // invalid or multi-point frames, and same-device order remain barriers.
                if (windowMs > 0 && this.#state === 'RUNNING' && point?.valid === true
                    && frame.positions.length === 1 && frame.devices.length === 0
                    && frame.events.length === 0 && frame.invalidItems === 0) {
                    if (devicesInWindow.has(point.deviceId)) flush();
                    ordinary.push(point);
                    devicesInWindow.add(point.deviceId);
                    if (ordinary.length === 16 * (this.#config.writeLanes ?? 1)) flush();
                    else if (positionTimer === undefined) positionTimer = setTimeout(flush, windowMs);
                    return;
                }
                flush();
                dispatch(frame);
            };
            socket.onclose = () => end('SOCKET_CLOSED');
            socket.onerror = () => end('SOCKET_ERROR');
        });
    }
    async #reconcile() {
        const devices = await this.#client.devices();
        const current = new Set(devices.map((device) => device.id));
        for (const id of this.#registry.keys()) {
            if (!current.has(id)) {
                this.#registry.delete(id);
                this.#gate.forget(id);
            }
        }
        // REST latest positions and Traccar's cached on-open push overlap; the gate deduplicates them.
        await this.#process({
            devices, positions: await this.#client.positions(), events: [], invalidItems: 0, reconciliation: true,
        });
    }
    async #process(frame) {
        this.#counters.invalidItems += frame.invalidItems;
        for (const device of frame.devices) {
            const prior = this.#registry.get(device.id);
            // A provider ID that now reports a different uniqueId is a new identity; drop its ordering history.
            if (prior !== undefined && prior !== device.uniqueId)
                this.#gate.forget(device.id);
            this.#registry.set(device.id, device.uniqueId);
        }
        const now = this.#now();
        const positions = [];
        const invalidPositions = [];
        for (const position of frame.positions) {
            const uniqueId = this.#registry.get(position.deviceId);
            if (uniqueId === undefined) {
                this.#counters.unknownDevice++;
                continue;
            }
            const verdict = this.#gate.admit(position, now);
            if (verdict === 'INVALID')
                invalidPositions.push(normalizePosition(position, uniqueId));
            if (verdict !== 'ACCEPT') {
                this.#counters[verdictCounter[verdict]]++;
                continue;
            }
            positions.push(normalizePosition(position, uniqueId));
        }
        const events = [];
        for (const event of frame.events) {
            if (!this.#registry.has(event.deviceId)) {
                this.#counters.unknownDevice++;
                continue;
            }
            if (this.#seenEvents.has(event.id) || events.some((seen) => seen.id === event.id)) {
                this.#counters.eventsDuplicate++;
                continue;
            }
            events.push(event);
        }
        if (frame.devices.length === 0 && positions.length === 0 && invalidPositions.length === 0 && events.length === 0)
            return;
        try {
            await this.#sink({
                devices: frame.devices, positions, invalidPositions, events, reconciliation: frame.reconciliation === true,
            });
        }
        catch (error) {
            // Forget watermarks so reconnect reconciliation redelivers what the sink failed to store.
            this.#gate.clear();
            throw new Error('SINK_FAILURE', { cause: error });
        }
        for (const event of events)
            this.#rememberEvent(event.id);
        this.#counters.positionsAccepted += positions.length;
        this.#counters.eventsAccepted += events.length;
        if (positions.length > 0)
            this.#lastPositionAt = Math.max(this.#lastPositionAt??0,now);
    }
    #rememberEvent(id) {
        this.#seenEvents.add(id);
        if (this.#seenEvents.size > EVENT_MEMORY) {
            const oldest = this.#seenEvents.values().next().value;
            if (oldest !== undefined)
                this.#seenEvents.delete(oldest);
        }
    }
    /** Returns undefined for a keepalive. Throws FrameError when continuity can no longer be trusted. */
    #parseFrame(data) {
        if (typeof data !== 'string' || Buffer.byteLength(data, 'utf8') > this.#config.maxFrameBytes)
            throw new FrameError();
        let value;
        try {
            value = JSON.parse(data);
        }
        catch {
            throw new FrameError();
        }
        if (typeof value !== 'object' || value === null || Array.isArray(value))
            throw new FrameError();
        const row = value;
        // Unknown keys (including `logs`, which the bridge never requests) are ignored.
        const lists = [row.devices, row.positions, row.events];
        if (lists.every((list) => list === undefined))
            return undefined;
        if (lists.some((list) => list !== undefined && !Array.isArray(list)))
            throw new FrameError();
        const total = lists.reduce((sum, list) => sum + (list?.length ?? 0), 0);
        if (total > this.#config.maxFrameItems)
            throw new FrameError();
        const frame = { devices: [], positions: [], events: [], invalidItems: 0 };
        const collect = (list, parse, into) => {
            for (const item of list ?? []) {
                try {
                    into.push(parse(item));
                }
                catch {
                    frame.invalidItems++;
                }
            }
        };
        collect(row.devices, parseDevice, frame.devices);
        collect(row.positions, parsePosition, frame.positions);
        collect(row.events, parseEvent, frame.events);
        return frame;
    }
    #setState(state) {
        if (this.#state === state)
            return;
        // Once stopping, only the final STOPPED transition is allowed.
        if (this.#state === 'STOPPING' && state !== 'STOPPED')
            return;
        this.#state = state;
        this.#stateSince = this.#now();
        this.#log('Tracking bridge state', { state });
    }
}
function reasonOf(error) {
    if (error instanceof TraccarError)
        return error.code;
    if (error instanceof Error && error.message === 'SINK_FAILURE')
        return 'SINK_FAILURE';
    return 'UNEXPECTED_ERROR';
}
