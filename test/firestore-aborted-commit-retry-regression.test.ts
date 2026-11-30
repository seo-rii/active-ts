import test from 'node:test';
import assert from 'node:assert/strict';
import {
	ActiveTsConfigurationError,
	ActiveTsConflictError,
	ActiveTsUnknownTransactionOutcomeError,
	type ResolvedModelMeta
} from '../src/index.js';
import { createFirestoreStoreAdapter } from '../src/adapters/store/firestore.js';

type Counter = { id: number; score: number };

const meta: ResolvedModelMeta<Counter> = {
	model: class {},
	name: 'firestore_commit_retry_counter',
	store: 'default',
	idField: 'id',
	readValidation: 'off',
	indexes: [],
	searchIndexes: [],
	relations: new Map(),
	hooks: {},
	views: new Map(),
	policies: new Map(),
	scopes: new Map(),
	fieldCodecs: new Map(),
	fieldTypes: new Map()
};

const clone = <T>(value: T): T => (value === undefined ? value : structuredClone(value));
const sdkError = (code: number, message: string) => Object.assign(new Error(message), { code });

// Shaped like the SDK: one transaction object for every attempt, a commit()
// the SDK itself calls after the callback, and a callback retry after a
// failed commit with a retryable status. `commitOutcomes` scripts each commit:
// an error rejects it, and `applied: true` also applies the writes first, as
// a commit whose response was lost does.
function sdkLikeFirestore(
	commitOutcomes: Array<{ error: unknown; applied?: boolean } | undefined>,
	shape: { freeze?: boolean; commit?: boolean } = {}
) {
	const rows = new Map<string, Record<string, unknown>>();
	const path = (id: number) => `${meta.name}/number:${id}`;
	const snapshot = (docPath: string) => {
		const id = docPath.slice(docPath.indexOf('/') + 1);
		const row = rows.get(docPath);
		return row ? { exists: true, id, data: () => clone(row) } : { exists: false, id };
	};
	type Ref = { path: string };
	const retryable = (error: unknown) => {
		const code = (error as { code?: unknown } | undefined)?.code;
		return code === 10 || code === 14 || code === 16 || code === 4;
	};
	let commits = 0;
	let rollbacks = 0;
	const client = {
		collection: (name: string) => ({ doc: (id: string) => ({ path: `${name}/${id}` }) }),
		getAll: async (...refs: Ref[]) => refs.map((item) => snapshot(item.path)),
		runTransaction: async (callback: (transaction: unknown) => Promise<unknown>, options?: { maxAttempts?: number }) => {
			let writes: Array<() => void> = [];
			const transaction: Record<string, unknown> = {
				get: async (item: Ref) => snapshot(item.path),
				set: (item: Ref, data: Record<string, unknown>) => {
					writes.push(() => rows.set(item.path, clone(data)));
					return transaction;
				},
				create: (item: Ref, data: Record<string, unknown>) => {
					writes.push(() => rows.set(item.path, clone(data)));
					return transaction;
				},
				delete: (item: Ref) => {
					writes.push(() => rows.delete(item.path));
					return transaction;
				},
				rollback: async () => {
					rollbacks++;
				}
			};
			if (shape.commit !== false) {
				transaction.commit = async () => {
					const outcome = commitOutcomes[commits++];
					if (outcome === undefined || outcome.applied) for (const apply of writes) apply();
					if (outcome !== undefined) throw outcome.error;
				};
			}
			if (shape.freeze) Object.freeze(transaction);
			const commit = transaction.commit as (() => Promise<void>) | undefined;
			let lastError: unknown;
			for (let attempt = 0; attempt < (options?.maxAttempts ?? 5); attempt++) {
				writes = [];
				try {
					const result = await callback(transaction);
					// The SDK calls commit() through the transaction object.
					if (commit) await (transaction.commit as () => Promise<void>)();
					else {
						const outcome = commitOutcomes[commits++];
						if (outcome === undefined || outcome.applied) for (const apply of writes) apply();
						if (outcome !== undefined) throw outcome.error;
					}
					return result;
				} catch (error) {
					await (transaction.rollback as () => Promise<void>)();
					lastError = error;
					if (!retryable(error)) break;
				}
			}
			throw lastError;
		}
	};
	return {
		client,
		seed: (id: number, score: number) => rows.set(path(id), { id, score }),
		score: (id: number) => rows.get(path(id))?.score,
		commits: () => commits,
		rollbacks: () => rollbacks
	};
}

async function increment(fake: ReturnType<typeof sdkLikeFirestore>, native?: Record<string, unknown>) {
	const adapter = await createFirestoreStoreAdapter({ client: fake.client });
	let callbacks = 0;
	const run = adapter.transaction!(async (tx) => {
		callbacks++;
		const row = (await tx.get(meta, 1)) as Counter;
		await tx.update(meta, 1, { ...row, score: row.score + 1 });
		return row.score + 1;
	}, native ? { native } : undefined);
	return { run, callbacks: () => callbacks };
}

test('Firestore lets the SDK retry a transaction whose commit was aborted', async () => {
	const fake = sdkLikeFirestore([{ error: sdkError(10, 'Transaction lock timeout.') }, undefined]);
	fake.seed(1, 0);
	const { run, callbacks } = await increment(fake);
	assert.equal(await run, 1);
	assert.equal(callbacks(), 2, 'the callback runs again after the aborted commit');
	assert.equal(fake.commits(), 2);
	assert.equal(fake.score(1), 1, 'the aborted attempt applied nothing');
});

test('Firestore also follows the SDK retry after another commit rejection that applied nothing', async () => {
	const fake = sdkLikeFirestore([{ error: sdkError(16, 'credentials expired') }, undefined]);
	fake.seed(1, 4);
	const { run, callbacks } = await increment(fake);
	assert.equal(await run, 5);
	assert.equal(callbacks(), 2);
	assert.equal(fake.score(1), 5);
});

test('Firestore reports a commit aborted on every attempt as a conflict', async () => {
	const aborted = sdkError(10, 'Transaction lock timeout.');
	for (const maxAttempts of [1, 3]) {
		const fake = sdkLikeFirestore(Array.from({ length: maxAttempts }, () => ({ error: aborted })));
		fake.seed(1, 0);
		const { run, callbacks } = await increment(fake, { maxAttempts });
		await assert.rejects(run, (error: unknown) => {
			assert.ok(error instanceof ActiveTsConflictError, String(error));
			assert.match((error as Error).message, /Firestore transaction aborted: .*Transaction lock timeout/);
			assert.equal((error as { cause?: unknown }).cause, aborted);
			return true;
		});
		assert.equal(callbacks(), maxAttempts);
		assert.equal(fake.score(1), 0);
	}
});

test('Firestore never reruns the callback after a commit whose outcome is unknown', async () => {
	const lost = sdkError(14, 'connection lost');
	// The commit applied, its response was lost, and the SDK would retry.
	const fake = sdkLikeFirestore([{ error: lost, applied: true }, undefined]);
	fake.seed(1, 0);
	const { run, callbacks } = await increment(fake);
	await assert.rejects(run, (error: unknown) => {
		assert.ok(error instanceof ActiveTsUnknownTransactionOutcomeError, String(error));
		assert.equal(error.phase, 'commit');
		assert.equal(error.cause, lost);
		assert.match(error.message, /commit outcome is unknown: .*connection lost/);
		return true;
	});
	assert.equal(callbacks(), 1, 'a second run would apply the increment twice');
	assert.equal(fake.commits(), 1);
	assert.equal(fake.score(1), 1);
});

test('Firestore stays conservative when it cannot observe why the SDK retried', async () => {
	const aborted = sdkError(10, 'Transaction lock timeout.');
	for (const shape of [{ freeze: true }, { commit: false }]) {
		const fake = sdkLikeFirestore([{ error: aborted }, undefined], shape);
		fake.seed(1, 0);
		const { run, callbacks } = await increment(fake);
		await assert.rejects(run, (error: unknown) => {
			assert.ok(error instanceof ActiveTsConfigurationError, String(error));
			assert.match((error as Error).message, /write outcome is unknown because the Firestore SDK retried/);
			return true;
		});
		assert.equal(callbacks(), 1, JSON.stringify(shape));
		assert.equal(fake.score(1), 0);
	}
});
