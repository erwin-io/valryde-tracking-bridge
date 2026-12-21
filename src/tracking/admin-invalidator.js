import Pusher from 'pusher';

export const ADMIN_TRACKING_CHANNEL = 'private-valryde-admin-tracking-v1';
export const ADMIN_TRACKING_EVENT = 'tracking-changed';

/**
 * Coalesces post-commit signals without holding up ingestion or providing a data feed.
 * Client REST reconciliation remains authoritative. A transient provider outage never undoes a write.
 */
export function createAdminInvalidator({ publish, log = () => {}, intervalMs = 1_000 }) {
    let pending = false;
    let running = false;
    let timer;
    let stopped = false;
    const queue = () => {
        if (stopped || running || timer !== undefined)
            return;
        timer = setTimeout(() => {
            timer = undefined;
            if (!pending || stopped)
                return;
            pending = false;
            running = true;
            void Promise.resolve().then(() => publish(ADMIN_TRACKING_CHANNEL, ADMIN_TRACKING_EVENT, { schemaVersion: 1 }))
                .catch(() => log('Admin realtime invalidation unavailable'))
                .finally(() => { running = false; if (pending) queue(); });
        }, intervalMs);
        timer.unref?.();
    };
    return {
        notify() { if (!stopped) { pending = true; queue(); } },
        close() { stopped = true; pending = false; clearTimeout(timer); timer = undefined; },
    };
}
export function configuredAdminInvalidator(source, log) {
    if (source.PUSHER_ADMIN_TRACKING_ENABLED !== 'true')
        return undefined;
    const { PUSHER_APP_ID: appId, PUSHER_KEY: key, PUSHER_SECRET: secret, PUSHER_CLUSTER: cluster } = source;
    if (!appId || !key || !secret || !cluster || !/^[a-z0-9-]{1,20}$/.test(cluster)) {
        log('Admin realtime invalidation is disabled: missing provider configuration');
        return undefined;
    }
    const pusher = new Pusher({ appId, key, secret, cluster, useTLS: true, timeout: 2_000 });
    return createAdminInvalidator({ publish: (channel, event, payload) => pusher.trigger(channel, event, payload), log });
}
