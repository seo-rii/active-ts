import test from 'node:test';
import assert from 'node:assert/strict';
import { createRedisValkeyCacheAdapter } from '../src/adapters/cache/redis-valkey.js';

function clientFixture() {
	let active = 0, peak = 0, calls = 0;
	const values = new Map<string, number>();
	const client = {
		mGet: async (keys: string[]) => keys.map(() => null), mSet: async () => 'OK', del: async () => 0,
		multi: () => ({ set() { return this; }, exec: async () => [] }),
		async eval(script: string, options: { keys: string[] }) {
			calls++; active++; peak = Math.max(peak, active);
			const call = calls;
			await new Promise<void>(resolve => setImmediate(resolve));
			if (call % 2 === 1) await new Promise<void>(resolve => setImmediate(resolve));
			active--;
			return script.includes('return { value, version }') ? [JSON.stringify(values.get(options.keys[0]) ?? null), 'revision'] : 1;
		}
	};
	return { client, values, state: () => ({ active, peak, calls }), reset: () => { peak = 0; calls = 0; } };
}

test('Redis script operations respect configured concurrency and preserve result order', async () => {
	const fixture = clientFixture();
	const adapter = await createRedisValkeyCacheAdapter({ client: fixture.client, maxConcurrency: 2 });
	const keys = Array.from({ length: 9 }, (_, index) => `key-${index}`);
	keys.forEach((key, index) => fixture.values.set(adapter.codecKey!(key), index));
	const ordered = await adapter.getManyVersioned!(keys);
	assert.deepEqual(ordered.map(entry => entry.value), keys.map((_, index) => index));
	for (const operation of [
		() => adapter.getManyVersioned!(keys),
		() => adapter.setManyVersioned!(keys.map((key, index) => [key, index, 'revision'])),
		() => adapter.invalidateMany!(keys),
		() => adapter.setMany(keys.map((key, index) => [key, index])),
		() => adapter.deleteMany(keys)
	]) {
		fixture.reset();
		const result = await operation();
		assert.deepEqual(fixture.state(), { active: 0, peak: 2, calls: 9 });
		if (Array.isArray(result)) assert.equal(result.length, keys.length);
	}
});

test('a Redis batch waits for dispatched peers before rejecting and stops queued work', async () => {
	const fixture = clientFixture();
	let calls = 0, pendingPeer = true;
	fixture.client.eval = async () => {
		const index = calls++;
		if (index === 0) throw undefined;
		await new Promise<void>(resolve => setImmediate(resolve));
		pendingPeer = false;
		return 1;
	};
	const adapter = await createRedisValkeyCacheAdapter({ client: fixture.client, maxConcurrency: 2 });
	let rejected = false;
	try { await adapter.invalidateMany!(['a', 'b', 'c', 'd']); }
	catch (error) { rejected = true; assert.equal(error, undefined); }
	assert.equal(rejected, true);
	assert.equal(pendingPeer, false);
	assert.equal(calls, 2);
});

test('Redis maxConcurrency validates data properties before creating a client', async () => {
	for (const maxConcurrency of [0, -1, 1.5, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
		await assert.rejects(createRedisValkeyCacheAdapter({ maxConcurrency }), /positive safe integer/);
	}
	let read = false;
	await assert.rejects(createRedisValkeyCacheAdapter({ get maxConcurrency() { read = true; return 2; } }), /data property/);
	assert.equal(read, false);
});

test('Redis script batches validate every physical version key before the first command', async () => {
	const fixture = clientFixture();
	const adapter = await createRedisValkeyCacheAdapter({ client: fixture.client, maxConcurrency: 1 });
	const long = 'x'.repeat(3063);
	assert.equal(adapter.codecKey!(long).length, 4095);
	for (const operation of [
		() => adapter.setMany([['a', 1], [long, 2]]),
		() => adapter.setManyVersioned!([['a', 1, 'v'], [long, 2, 'v']]),
		() => adapter.getManyVersioned!(['a', long]),
		() => adapter.deleteMany(['a', long]),
		() => adapter.invalidateMany!(['a', long])
	]) {
		await assert.rejects(operation(), /physical cache version key/);
		assert.equal(fixture.state().calls, 0);
	}
});

test('Redis mGet keeps eager decoding by default and bounds opt-in decoding in input order', async () => {
	for (const limit of [undefined, 1, 3]) {
		const { client } = clientFixture();
		const keys = Array.from({ length: 30 }, (_, index) => 'key-' + index);
		const payloads = keys.map((_, index) => index === 4 ? null : String(index));
		let reads = 0, active = 0, peak = 0;
		const options = {
			client: { ...client, mGet: async () => { reads++; return payloads; } },
			maxConcurrency: 1, maxDecodeConcurrency: limit,
			codec: {
				name: 'async-numbers', encode: String,
				async decode(value: string | Buffer) {
					peak = Math.max(peak, ++active);
					await new Promise<void>(resolve => setImmediate(resolve));
					if (Number(value) % 2 === 0) await new Promise<void>(resolve => setImmediate(resolve));
					active--;
					return Number(value);
				}
			}
		};
		const adapter = await createRedisValkeyCacheAdapter(options);
		options.maxDecodeConcurrency = 12;
		assert.deepEqual(await adapter.getMany(keys), payloads.map(value => value === null ? undefined : Number(value)));
		assert.deepEqual({ reads, active, peak }, { reads: 1, active: 0, peak: limit ?? 29 });
	}
});

test('Redis bounded decoding stops queued work and settles peers before reporting the first rejection', async () => {
	const { client } = clientFixture();
	const started: string[] = [];
	let peerFinished = false;
	const adapter = await createRedisValkeyCacheAdapter({
		client: { ...client, mGet: async () => ['a', 'b', 'c', 'd'] },
		maxDecodeConcurrency: 2,
		codec: {
			name: 'failure', encode: String,
			async decode(value) {
				started.push(String(value));
				if (value === 'a') throw undefined;
				await new Promise<void>(resolve => setImmediate(resolve));
				peerFinished = true;
				throw new Error('late peer');
			}
		}
	});
	let rejected = false;
	try { await adapter.getMany(['a', 'b', 'c', 'd']); }
	catch (error) { rejected = true; assert.equal(error, undefined); }
	assert.equal(rejected, true);
	assert.equal(peerFinished, true);
	assert.deepEqual(started, ['a', 'b']);
});

test('Redis bounded decoding snapshots queued buffers before the first codec call', async () => {
	const { client } = clientFixture();
	const queued = Buffer.from('before');
	const adapter = await createRedisValkeyCacheAdapter({
		client: { ...client, mGet: async () => ['first', queued] },
		maxDecodeConcurrency: 1,
		codec: {
			name: 'mutating', encode: String,
			decode(value) {
				if (value === 'first') queued.fill(0);
				const result = String(value);
				if (Buffer.isBuffer(value)) value.fill(1);
				return result;
			}
		}
	});
	assert.deepEqual(await adapter.getMany(['first', 'second']), ['first', 'before']);
	assert.deepEqual(queued, Buffer.alloc(6));
});

test('Redis versioned reads respect both script and decode limits', async () => {
	for (const [maxConcurrency, maxDecodeConcurrency] of [[1, 3], [4, 2]]) {
		const fixture = clientFixture();
		const cache = await createRedisValkeyCacheAdapter({ client: fixture.client, maxConcurrency, maxDecodeConcurrency });
		const keys = ['one', 'two', 'three', 'four'];
		keys.forEach((key, index) => fixture.values.set(cache.codecKey!(key), index));
		assert.deepEqual((await cache.getManyVersioned!(keys)).map(entry => entry.value), [0, 1, 2, 3]);
		assert.equal(fixture.state().peak, Math.min(maxConcurrency, maxDecodeConcurrency));
	}
});

test('Redis maxDecodeConcurrency validates data properties before creating a client', async () => {
	for (const value of [0, -1, 1.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1, '2', null]) {
		await assert.rejects(createRedisValkeyCacheAdapter({ maxDecodeConcurrency: value as number }), /maxDecodeConcurrency must be a positive safe integer/);
	}
	let read = false;
	await assert.rejects(createRedisValkeyCacheAdapter({ get maxDecodeConcurrency() { read = true; return 1; } }), /data property/);
	assert.equal(read, false);
});

test('Redis bounded mGet preflights payload sizes before starting any decoders', async () => {
	const { client } = clientFixture();
	let calls = 0;
	const cache = await createRedisValkeyCacheAdapter({
		client: { ...client, mGet: async () => ['ok', Buffer.from('abc')] },
		maxDecodeConcurrency: 1, maxPayloadBytes: 2,
		codec: { name: 'bytes', encode: String, decode(value) { calls++; return String(value); } }
	});
	await assert.rejects(cache.getMany(['a', 'b']), /exceeds maxPayloadBytes/);
	assert.equal(calls, 0);
});
