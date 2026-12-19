export function normalizePosition(position, uniqueId) {
    return {
        deviceId: position.deviceId, uniqueId, positionId: position.id,
        latitude: position.latitude, longitude: position.longitude,
        fixTime: position.fixTime, deviceTime: position.deviceTime, serverTime: position.serverTime,
        speedKph: position.speed * 1.852,
        heading: position.course === 360 ? 0 : position.course,
        motion: position.motion ?? null,
    };
}
/**
 * Per-device in-memory ordering by GPS fix time. Receipt/server time never makes an older fix newer.
 * shortcut: watermarks reset on restart, so 13b's guarded DB upsert must remain the durable ordering authority.
 */
export class TelemetryGate {
    futureToleranceMs;
    #last = new Map();
    constructor(futureToleranceMs) {
        this.futureToleranceMs = futureToleranceMs;
    }
    admit(position, nowMs) {
        if (!position.valid)
            return 'INVALID';
        const fixMs = Date.parse(position.fixTime);
        if (fixMs > nowMs + this.futureToleranceMs)
            return 'FUTURE';
        const last = this.#last.get(position.deviceId);
        if (last !== undefined) {
            if (position.id === last.id || fixMs === last.fixMs)
                return 'DUPLICATE';
            if (fixMs < last.fixMs)
                return 'OUT_OF_ORDER';
        }
        this.#last.set(position.deviceId, { id: position.id, fixMs });
        return 'ACCEPT';
    }
    forget(deviceId) {
        this.#last.delete(deviceId);
    }
    clear() {
        this.#last.clear();
    }
}
