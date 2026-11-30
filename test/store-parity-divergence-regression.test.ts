import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { MemoryStoreAdapter, type AggregatePlan, type QueryPlan, type QueryResult } from '../src/index.js';
import {
	createStoreParityFixture,
	runStoreAdapterDifferentialContract,
	type StoreAdapterDifferentialReport,
	type StoreParityDivergence
} from '../src/testing/index.js';

const passing = { queries: 29, aggregates: 6, pages: 6, rejections: 4, skipped: 0 };
const unsorted = (plan: QueryPlan) => !plan.sort?.length && plan.limit === undefined && plan.offset === undefined;
const hasWhere = (plan: QueryPlan, op: string, value: unknown) =>
	plan.where.some((where) => where.field === 'label' && where.op === op && where.value === value);
const caseName = (op: string, value: string) => `label-${op}-${JSON.stringify(value)}`;

/** A memory store whose query results pass through `results`. */
function queryStore(results: (result: QueryResult, plan: QueryPlan) => QueryResult) {
	return new (class extends MemoryStoreAdapter {
		override async query(...[model, plan, options]: Parameters<MemoryStoreAdapter['query']>) {
			return results(await super.query(model, plan, options), plan);
		}
	})();
}

test('Differential contract compares a complete unsorted result as a set of rows', async () => {
	// Datastore and Firestore return an unsorted native result in key order,
	// where "number:11" sorts before "number:2". The memory store uses id order.
	let reversed = 0;
	const anyOrder = queryStore((result, plan) => {
		if (!unsorted(plan) || result.list.length < 2) return result;
		reversed++;
		return { ...result, list: [...result.list].reverse() };
	});
	assert.deepEqual(await runStoreAdapterDifferentialContract(anyOrder, { seed: 17 }), { seed: 17, ...passing });
	assert.ok(reversed >= 10, 'several unsorted cases return more than one row');

	// Membership stays exact: a missing, foreign or repeated row still fails.
	const target = caseName('>=', 'a\0z');
	const mutations: Record<string, (list: any[]) => any[]> = {
		missing: (list) => list.slice(1),
		foreign: (list) => [{ ...list[0], id: 9999 }, ...list.slice(1)],
		changed: (list) => [{ ...list[0], score: -1 }, ...list.slice(1)],
		repeated: (list) => [list[1], ...list.slice(1)]
	};
	for (const [label, mutate] of Object.entries(mutations)) {
		const candidate = queryStore((result, plan) => {
			if (!hasWhere(plan, '>=', 'a\0z')) return result;
			const list = mutate([...result.list].reverse());
			return { ...result, list, count: list.length };
		});
		await assert.rejects(
			runStoreAdapterDifferentialContract(candidate, { seed: 17 }),
			(error: Error) => error.message === `Store parity memory seed=17 case=${target}`,
			label
		);
	}

	// A sort, a limit or an offset keeps the comparison ordered.
	for (const name of ['label-asc', 'mixed-desc-page']) {
		const expected = createStoreParityFixture(17).queries.find((entry) => entry.name === name)!.plan;
		const candidate = queryStore((result, plan) => plan.cursor === undefined &&
			plan.sort[0]?.field === expected.sort[0].field && plan.sort[0].direction === expected.sort[0].direction &&
			plan.limit === expected.limit && plan.offset === expected.offset
			? { ...result, list: [...result.list].reverse() }
			: result);
		await assert.rejects(runStoreAdapterDifferentialContract(candidate, { seed: 17 }), new RegExp(`seed=17 case=${name}$`));
	}
});

test('Differential contract can run to completion and return every divergence', async () => {
	const boom = new Error('aggregate backend failure');
	const build = () => {
		const candidate = queryStore((result, plan) => {
			if (hasWhere(plan, '<', '\uE000')) return { ...result, count: (result.count ?? 0) + 1 };
			if (hasWhere(plan, '=', 'a\0z')) return { ...result, more: true };
			if (plan.sort[0]?.field === 'label' && plan.limit === 3 && plan.cursor !== undefined) return { ...result, more: false };
			return result;
		});
		const aggregate = candidate.aggregate.bind(candidate);
		candidate.aggregate = async (model, plan: AggregatePlan) => {
			if (plan.where.some((where) => where.value === 'average_3')) throw boom;
			return aggregate(model, plan);
		};
		return candidate;
	};
	const expected = [caseName('=', 'a\0z'), caseName('<', '\uE000'), 'average_3', 'memory-cursor-3'];

	const candidate = build();
	const reference = new MemoryStoreAdapter();
	const report: StoreAdapterDifferentialReport = await runStoreAdapterDifferentialContract(candidate, {
		seed: 29, modelName: 'parity_collect', reference, divergences: 'collect'
	});
	const { divergences, ...counts } = report;
	// Every case ran, including the ones after the first divergence.
	assert.deepEqual(counts, { seed: 29, ...passing });
	assert.deepEqual(divergences.map((entry) => entry.name), expected);
	for (const entry of divergences satisfies StoreParityDivergence[]) {
		assert.equal(entry.error.message, `Store parity memory seed=29 case=${entry.name}`);
	}
	assert.equal((divergences[0].error.cause as Error).name, 'AssertionError');
	assert.equal(divergences[2].error.cause, boom);
	assert.equal(candidate.dump('parity_collect').length, 0);
	assert.equal(reference.dump('parity_collect').length, 0);

	// The default still rejects at the first divergence with the same error, and
	// a run without divergences has an empty list and the usual counters.
	for (const options of [{}, { divergences: 'throw' as const }]) {
		await assert.rejects(
			runStoreAdapterDifferentialContract(build(), { seed: 29, ...options }),
			(error: Error) => error.message === divergences[0].error.message && (error.cause as Error).name === 'AssertionError'
		);
	}
	assert.deepEqual(
		await runStoreAdapterDifferentialContract(new MemoryStoreAdapter(), { seed: 29, divergences: 'collect' }),
		{ seed: 29, ...passing, divergences: [] }
	);
	assert.deepEqual(await runStoreAdapterDifferentialContract(new MemoryStoreAdapter(), { seed: 29 }), { seed: 29, ...passing });
	await assert.rejects(
		runStoreAdapterDifferentialContract(new MemoryStoreAdapter(), { divergences: 'all' as 'collect' }),
		/divergences must be "throw" or "collect"/
	);

	// Without UTF-16 string order a store pages against its own unpaged result.
	// One that cannot produce it fails every page size.
	const unpaged = new Error('unpaged query failure');
	const noUnpaged = () => new (class extends MemoryStoreAdapter {
		override readonly capabilities = { ...new MemoryStoreAdapter().capabilities, utf16StringOrder: false };
		override async query(...[model, plan, options]: Parameters<MemoryStoreAdapter['query']>) {
			if (plan.sort[0]?.field === 'label' && plan.limit === undefined) throw unpaged;
			return super.query(model, plan, options);
		}
	})();
	const pages = await runStoreAdapterDifferentialContract(noUnpaged(), { seed: 29, divergences: 'collect' });
	assert.deepEqual(pages.divergences.map((entry) => [entry.name, entry.error.cause]), [
		['memory-cursor-1', unpaged], ['memory-cursor-3', unpaged], ['memory-cursor-7', unpaged]
	]);
	assert.equal(pages.pages, 6);
	await assert.rejects(runStoreAdapterDifferentialContract(noUnpaged(), { seed: 29 }), (error) => error === unpaged);
});

test('Differential contract merges candidate aggregate metadata taken after the fixture is written', async () => {
	// Like the Datastore adapter, this store only scans several aggregate specs
	// at an explicit snapshot.
	const build = () => {
		const seen: unknown[] = [];
		const candidate = new MemoryStoreAdapter();
		const aggregate = candidate.aggregate.bind(candidate);
		candidate.aggregate = async (model, plan: AggregatePlan) => {
			seen.push(plan.meta);
			if (plan.aggregates.length > 1 && plan.aggregates.some((spec) => spec.op === 'avg') && plan.meta?.snapshot === undefined) {
				throw new Error('multi-spec averages need a snapshot');
			}
			const { meta: _meta, ...rest } = plan;
			return aggregate(model, rest);
		};
		return { candidate, seen };
	};
	const averages = ['average_0', 'average_1', 'average_2', 'average_3', 'average_4'];
	const without = build();
	const blocked = await runStoreAdapterDifferentialContract(without.candidate, { seed: 17, divergences: 'collect' });
	assert.deepEqual(blocked.divergences.map((entry) => entry.name), averages);

	const supplied = build();
	const reference = new MemoryStoreAdapter();
	const referenceAggregate = reference.aggregate.bind(reference);
	reference.aggregate = async (model, plan: AggregatePlan) => {
		assert.equal(plan.meta, undefined, 'the reference plan is left alone');
		return referenceAggregate(model, plan);
	};
	const rowsAtCall: number[] = [];
	const result = await runStoreAdapterDifferentialContract(supplied.candidate, {
		seed: 17, modelName: 'parity_aggregate_meta', reference,
		candidateAggregateMeta: async () => {
			rowsAtCall.push(supplied.candidate.dump('parity_aggregate_meta').length);
			return { snapshot: 42 };
		}
	});
	assert.deepEqual(result, { seed: 17, ...passing });
	assert.deepEqual(rowsAtCall, [createStoreParityFixture(17).rows.length], 'called once, after the rows are written');
	assert.deepEqual(supplied.seen, Array.from({ length: 6 }, () => ({ snapshot: 42 })));
});

test('Backend smoke parity gate fails on a new divergence and on a known one that passes', async () => {
	// The gate lives with the backend smoke; it loads the built package.
	const gate = await import(pathToFileURL(resolve('test/integration/store-parity-gate.mjs')).href);
	const diverging = () => queryStore((result, plan) => hasWhere(plan, '<', '\uE000') ? { ...result, count: (result.count ?? 0) + 1 } : result);
	const name = caseName('<', '\uE000');
	const listed = { reason: 'test divergence', cause: /^Expected values to be strictly deep-equal/ };
	const run = (adapter: MemoryStoreAdapter, known: unknown, extra: object = {}) =>
		gate.runStoreParityGate({ target: 'memory', adapter, known, ...extra }) as Promise<void>;
	const silent = async (work: () => Promise<void>) => {
		const log = console.log;
		console.log = () => undefined;
		try { await work(); } finally { console.log = log; }
	};

	await silent(() => run(new MemoryStoreAdapter(), {}));
	await silent(() => run(diverging(), { [name]: listed }));
	await assert.rejects(
		run(diverging(), {}),
		(error: Error) => error.message.includes(`new divergence ${name}: `) && (error.cause as Error).message.endsWith(`case=${name}`)
	);
	await assert.rejects(run(new MemoryStoreAdapter(), { [name]: listed }), new RegExp('is listed as a known divergence but passed'));
	await assert.rejects(run(diverging(), { [name]: listed, 'label-asc': listed }), /label-asc is listed as a known divergence but passed/);
	// A listed rejection that turns into another failure, such as a wrong result, is not covered by its entry.
	await assert.rejects(
		run(diverging(), { [name]: { reason: 'a listed rejection', cause: /requires fieldType metadata/ } }),
		(error: Error) => error.message.includes(`${name} no longer fails as listed: Expected values to be strictly deep-equal`)
	);
	await assert.rejects(run(diverging(), { [name]: { ...listed, reason: ' ' } }), /needs a reason/);
	await assert.rejects(run(diverging(), { [name]: { reason: 'no failure' } }), /needs the failure it must keep showing/);
	await assert.rejects(gate.runStoreParityGate({ target: 'unlisted', adapter: new MemoryStoreAdapter() }), /No known-divergence list/);

	// A case is only skipped for a capability a store does not declare.
	const withoutOffset = new (class extends MemoryStoreAdapter {
		override readonly capabilities = { ...new MemoryStoreAdapter().capabilities, offset: false };
	})();
	await silent(() => run(withoutOffset, {}, { seeds: [17] }));

	// The shipped lists name each target and stay documented.
	type Known = Record<string, { reason: string; cause: RegExp }>;
	const shipped = gate.KNOWN_STORE_PARITY_DIVERGENCES as Record<string, Known>;
	assert.deepEqual(Object.keys(shipped), ['datastore', 'firestore']);
	assert.deepEqual(shipped.datastore, {});
	assert.deepEqual(Object.keys(shipped.firestore), ['mixed-asc-page', 'mixed-desc-page']);
	const fixtureNames = new Set(createStoreParityFixture(17).queries.map((entry) => entry.name));
	const docs = readFileSync('docs/testing.md', 'utf8');
	for (const [target, known] of Object.entries(shipped)) {
		for (const [knownName, entry] of Object.entries(known)) {
			assert.ok(fixtureNames.has(knownName), `${target} ${knownName} is a fixture case`);
			assert.ok(entry.reason.trim().length > 0 && entry.cause instanceof RegExp);
			assert.ok(docs.includes(`\`${knownName}\``), `docs/testing.md explains ${knownName}`);
		}
	}
});
