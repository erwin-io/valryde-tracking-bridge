import { afterEach, describe, expect, it, vi } from 'vitest';
import { createAdminInvalidator } from '../src/tracking/admin-invalidator.js';

afterEach(() => vi.useRealTimers());

describe('Admin post-commit invalidations', () => {
    it('coalesces notifications and never publishes vehicle or provider data', async () => {
        vi.useFakeTimers();
        const publish = vi.fn().mockResolvedValue(undefined);
        const invalidator = createAdminInvalidator({ publish });
        try {
            invalidator.notify(); invalidator.notify();
            await vi.advanceTimersByTimeAsync(999);
            expect(publish).not.toHaveBeenCalled();
            await vi.advanceTimersByTimeAsync(1);
            expect(publish).toHaveBeenCalledExactlyOnceWith('private-valryde-admin-tracking-v1', 'tracking-changed', { schemaVersion: 1 });
        } finally { invalidator.close(); }
    });

    it('can continue after a provider failure and cancels pending shutdown notifications', async () => {
        vi.useFakeTimers();
        const publish = vi.fn().mockRejectedValueOnce(new Error('provider failure')).mockResolvedValue(undefined);
        const log = vi.fn();
        const invalidator = createAdminInvalidator({ publish, log });
        invalidator.notify();
        await vi.advanceTimersByTimeAsync(1000);
        expect(log).toHaveBeenCalledExactlyOnceWith('Admin realtime invalidation unavailable');
        invalidator.notify();
        await vi.advanceTimersByTimeAsync(1000);
        expect(publish).toHaveBeenCalledTimes(2);
        invalidator.notify();
        invalidator.close();
        await vi.advanceTimersByTimeAsync(1000);
        expect(publish).toHaveBeenCalledTimes(2);
    });
});
