import test from 'node:test';
import assert from 'node:assert/strict';
import { MemoryCacheAdapter, type CacheAdapter } from '../src/index.js';
import { runCacheAdapterContract } from '../src/testing/index.js';

function versionedCache() {
	const base = new MemoryCacheAdapter();
	const versions = new Map<string, number>();
	const version = (key: string) => String(versions.get(key) ?? 0);
	const rotate = (key: string) => versions.set(key, Number(version(key)) + 1);
	const adapter = {
		kind: 'versioned-fixture',
		getMany: base.getMany.bind(base),
		async setMany(entries, options) {
			await base.setMany(entries, options);
			for (const [key] of entries) rotate(key);
		},
		async deleteMany(keys) {
			await base.deleteMany(keys);
			for (const key of keys) rotate(key);
		},
		async getManyVersioned(keys) {
			const values = await base.getMany(keys);
			return keys.map((key, index) => ({ value: values[index], version: version(key) }));
		},
		async setManyVersioned(entries) {
			const accepted: boolean[] = [];
			for (const [key, value, expected] of entries) {
				const current = expected === version(key);
				if (current) await this.setMany([[key, value]]);
				accepted.push(current);
			}
			return accepted;
		},
		async invalidateMany(keys) { await this.deleteMany(keys); }
	} satisfies CacheAdapter;
	return { adapter, base };
}

test('cache contracts exercise the full versioning protocol and clean up their keys', async () => {
	const { adapter, base } = versionedCache();
	await runCacheAdapterContract(adapter);
	assert.deepEqual(base.snapshot(), {});
});

test('cache contracts reject incomplete and malformed versioning methods before calling the adapter', async () => {
	const { adapter, base } = versionedCache();
	await assert.rejects(runCacheAdapterContract({ ...adapter, invalidateMany: undefined }), /together/);
	await assert.rejects(runCacheAdapterContract({ ...adapter, setManyVersioned: true as any }), /setManyVersioned/);
	let called = false;
	const accessor = Object.defineProperty(adapter, 'getManyVersioned', {
		enumerable: true, get() { called = true; return undefined; }
	});
	await assert.rejects(runCacheAdapterContract(accessor), /data property/);
	assert.equal(called, false);
	assert.equal(base.stats.deleteMany, 0);
});

test('cache contracts detect broken versioned reads, unconditional CAS and ignored invalidations', async () => {
	for (const changes of [
		{ getManyVersioned: async () => { throw undefined; } },
		{ setManyVersioned: async (entries: Array<[string, unknown, string]>) => entries.map(() => true) },
		{ invalidateMany: async () => {} }
	]) {
		const { adapter, base } = versionedCache();
		await assert.rejects(runCacheAdapterContract({ ...adapter, ...changes }));
		assert.deepEqual(base.snapshot(), {});
	}
});
