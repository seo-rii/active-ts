import test from 'node:test';
import assert from 'node:assert/strict';
import type { OutboxEvent } from '../src/core/outbox-types.js';
import { runSearchSyncMutationWithLease } from '../src/core/outbox-worker.js';

const now = Date.parse('2026-01-01T00:00:00.000Z');
const event: OutboxEvent = {
	id: 'lease', model: 'doc', modelId: 1, operation: 'update',
	createdAt: new Date(now).toISOString(), version: 1,
	leaseToken: 'lease-token', leaseExpiresAt: new Date(now + 90).toISOString()
};

function deferred() {
	let resolve!: () => void;
	const promise = new Promise<void>(done => { resolve = done; });
	return { promise, resolve };
}

test('a slow renewal finishes with the mutation without scheduling queued renewals', async t => {
	t.mock.timers.enable({ apis: ['Date', 'setTimeout', 'setInterval'], now });
	const release = deferred();
	const done = deferred();
	let renewals = 0;
	const pending = runSearchSyncMutationWithLease({
		append: async () => {},
		renewLease: async previous => {
			renewals++;
			await release.promise;
			return { ...previous, version: previous.version! + 1, leaseExpiresAt: new Date(Date.now() + 300).toISOString() };
		}
	}, event, true, () => done.promise);
	t.mock.timers.tick(30);
	await Promise.resolve();
	assert.equal(renewals, 1);
	t.mock.timers.tick(65);
	done.resolve();
	await Promise.resolve();
	release.resolve();
	const result = await pending;
	t.mock.timers.tick(1_000);
	assert.equal(renewals, 1);
	assert.equal(result.event.version, 2);
	assert.equal(result.current, true);
});

test('the next renewal follows the extended lease expiry', async t => {
	t.mock.timers.enable({ apis: ['Date', 'setTimeout', 'setInterval'], now });
	const done = deferred();
	let renewals = 0;
	const pending = runSearchSyncMutationWithLease({
		append: async () => {},
		renewLease: async previous => {
			renewals++;
			return { ...previous, version: previous.version! + 1, leaseExpiresAt: new Date(Date.now() + 300).toISOString() };
		}
	}, event, true, () => done.promise);
	t.mock.timers.tick(30);
	await new Promise<void>(resolve => setImmediate(resolve));
	t.mock.timers.tick(99);
	await new Promise<void>(resolve => setImmediate(resolve));
	assert.equal(renewals, 1);
	t.mock.timers.tick(1);
	done.resolve();
	const result = await pending;
	assert.equal(renewals, 2);
	assert.equal(result.event.version, 3);
});

test('a renewal rejection without a reason still fails delivery', async t => {
	t.mock.timers.enable({ apis: ['Date', 'setTimeout', 'setInterval'], now });
	const done = deferred();
	const pending = runSearchSyncMutationWithLease({
		append: async () => {},
		renewLease: async () => { throw undefined; },
		isLeaseCurrent: async () => true
	}, event, true, () => done.promise);
	t.mock.timers.tick(30);
	done.resolve();
	const result = await pending;
	assert.equal(result.current, false);
	assert.ok(result.renewalError instanceof Error);
});
