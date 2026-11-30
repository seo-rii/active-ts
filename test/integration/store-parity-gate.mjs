import assert from 'node:assert/strict';
import { MemoryStoreAdapter } from '../../build/src/index.js';
import { createStoreParityFixture, runStoreAdapterDifferentialContract } from '../../build/src/testing/index.js';

export const STORE_PARITY_GATE_SEEDS = [17, 29];

const FIRESTORE_UNTYPED_ORDER = /^Firestore adapter requires fieldType metadata for portable orderBy\("mixed"\)/;

// Differential-contract cases on which a Google adapter is known to differ
// from the memory store. Each entry gives the reason and the failure the case
// must keep showing; docs/testing.md lists the same cases. The gate fails on a
// diverging case that is not listed, on a listed case that passes, and on a
// listed case that fails in another way, so remove an entry together with the
// fix for it.
export const KNOWN_STORE_PARITY_DIVERGENCES = {
	datastore: {},
	firestore: {
		'mixed-asc-page': {
			reason: 'Firestore rejects orderBy() on a field without fieldType() metadata, and `mixed` holds several types.',
			cause: FIRESTORE_UNTYPED_ORDER
		},
		'mixed-desc-page': {
			reason: 'The same rejection as mixed-asc-page, for the descending page.',
			cause: FIRESTORE_UNTYPED_ORDER
		}
	}
};

function causeMessage(error) {
	const cause = error?.cause ?? error;
	return String(cause?.message ?? cause).split('\n')[0];
}

/** Throws unless the diverging cases are exactly the `known` ones, each failing as listed. */
export function assertKnownStoreParityDivergences(label, divergences, known) {
	const diverged = new Set();
	const problems = [];
	let unexpected;
	for (const { name, error } of divergences) {
		diverged.add(name);
		const message = causeMessage(error);
		if (!Object.hasOwn(known, name)) problems.push(`new divergence ${name}: ${message}`);
		else if (!known[name].cause.test(message)) problems.push(`${name} no longer fails as listed: ${message}`);
		else continue;
		unexpected ??= error;
	}
	for (const name of Object.keys(known)) {
		if (!diverged.has(name)) problems.push(`${name} is listed as a known divergence but passed; remove it from the list`);
	}
	if (problems.length) {
		throw new Error(`${label} differential contract does not match its known divergences:\n  ${problems.join('\n  ')}`, {
			cause: unexpected
		});
	}
}

/**
 * Runs the differential contract to completion against `adapter` and asserts
 * that it diverges from the memory store on exactly the known cases. Every
 * other fixture case must have run, or been skipped because one of the two
 * stores does not declare a capability the case requires.
 */
export async function runStoreParityGate({
	target, adapter, known = KNOWN_STORE_PARITY_DIVERGENCES[target], seeds = STORE_PARITY_GATE_SEEDS, candidateAggregateMeta
}) {
	assert.ok(known && typeof known === 'object', `No known-divergence list for store parity target "${target}".`);
	for (const [name, entry] of Object.entries(known)) {
		assert.ok(typeof entry?.reason === 'string' && entry.reason.trim(), `Known divergence ${name} needs a reason.`);
		assert.ok(entry.cause instanceof RegExp, `Known divergence ${name} needs the failure it must keep showing.`);
	}
	const reference = new MemoryStoreAdapter();
	const undeclared = (requires) => requires.some((flag) => adapter.capabilities?.[flag] !== true || reference.capabilities[flag] !== true);
	let cases = 0;
	let skipped = 0;
	for (const seed of seeds) {
		const fixture = createStoreParityFixture(seed);
		const report = await runStoreAdapterDifferentialContract(adapter, {
			seed, divergences: 'collect', ...(candidateAggregateMeta ? { candidateAggregateMeta } : {})
		});
		const label = `${target} seed=${seed}`;
		assertKnownStoreParityDivergences(label, report.divergences, known);
		// Nothing is skipped except by a capability the stores declare.
		const aggregates = adapter.capabilities?.aggregate === true && typeof adapter.aggregate === 'function';
		const expectedSkips = fixture.queries.filter((entry) => undeclared(entry.requires)).length +
			(aggregates ? fixture.aggregates.filter((entry) => undeclared(entry.requires)).length : fixture.aggregates.length);
		assert.equal(report.skipped, expectedSkips, `${label} skipped cases`);
		assert.equal(report.queries + report.aggregates + report.skipped, fixture.queries.length + fixture.aggregates.length, `${label} executed cases`);
		assert.equal(report.pages, 3 * (adapter.capabilities?.cursor === true ? 2 : 1), `${label} cursor cases`);
		assert.equal(report.rejections, 4, `${label} rejection cases`);
		cases += report.queries + report.aggregates + report.pages + report.rejections;
		skipped += report.skipped;
	}
	const names = Object.keys(known);
	console.log(`${target} differential contract passed for seeds ${seeds.join(', ')}: ${cases} cases run, ${skipped} skipped by capability, ` +
		`known divergences: ${names.length ? names.join(', ') : 'none'}.`);
}
