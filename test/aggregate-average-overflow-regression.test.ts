import test from 'node:test';
import assert from 'node:assert/strict';
import { Model, defineModel, createActiveTs, MemoryStoreAdapter, aggregateRows } from '../src/index.js';
import { createSqliteStoreAdapter } from '../src/adapters/store/sqlite.js';

type RowData = { id: number; value: number | null };
class AverageRow extends Model<RowData> {}
defineModel<RowData>('finite_average_overflow').id('id').fieldType('value', 'number').attach(AverageRow);

test('Memory and SQLite sums retain finite residuals after cancellation and reject true overflow', async (t) => {
	const sqlite = await createSqliteStoreAdapter();
	t.after(() => sqlite.close());
	for (const store of [new MemoryStoreAdapter(), sqlite]) {
		const context = createActiveTs({ stores: { default: store } });
		if (store === sqlite) await sqlite.schema!.apply([context.meta(AverageRow)], { mode: 'safe' });
		const Row = AverageRow.use(context);
		const max = Number.MAX_VALUE;
		for (const [values, expected] of [
			[[max, max, -max], max], [[-max, -max, max], -max],
			[[1e308, 1e308, -1e308], 1e308], [[1e308, -1e308, 1e308], 1e308],
			[[1e16, 1, -1e16], 1], [[1e16, -1e16, 1], 1],
			[[max, Number.MIN_VALUE, -max], Number.MIN_VALUE],
			[[null, null], 0], [[], 0], [[max, max], Infinity]
		] as Array<[Array<number | null>, number]>) {
			for (const [id, value] of values.entries()) await Row.create({ id, value });
			if (Number.isFinite(expected)) assert.equal(await Row.sum('value'), expected, `${store.kind} ${values}`);
			else await assert.rejects(Row.sum('value'), /finite/);
			for (const id of values.keys()) await store.delete(context.meta(AverageRow), id);
		}
	}
});

test('public averages remain finite when summing finite values would overflow', async () => {
	const Row = AverageRow.use(createActiveTs({ stores: { default: new MemoryStoreAdapter() } }));
	await Row.create({ id: 1, value: 1e308 });
	await Row.create({ id: 2, value: 1e308 });
	await Row.create({ id: 3, value: null });
	assert.equal(await Row.avg('value'), 1e308);
});

test('portable averages handle both signs, extreme differences, tiny values and empty inputs', () => {
	for (const [values, expected] of [
		[[1e308, 1e308], 1e308],
		[[-1e308, -1e308], -1e308],
		[[Number.MAX_VALUE, Number.MAX_VALUE], Number.MAX_VALUE],
		[Array(10_000).fill(Number.MAX_VALUE), Number.MAX_VALUE],
		[Array(10_000).fill(-Number.MAX_VALUE), -Number.MAX_VALUE],
		[[Number.MAX_VALUE, -Number.MAX_VALUE], 0],
		[[Number.MAX_VALUE, Number.MAX_VALUE, -Number.MAX_VALUE, -Number.MAX_VALUE], 0],
		[[Number.MIN_VALUE, Number.MIN_VALUE], Number.MIN_VALUE],
		[[0, 0], 0],
		[[1, 2, 3], 2],
		[[20, 30], 25],
		[[1, 49], 25],
		[[], null]
	] as Array<[number[], number | null]>) {
		assert.equal(aggregateRows(values.map((value) => ({ value })), [{ op: 'avg', field: 'value', as: 'avg' }]).avg, expected);
	}
});

test('averages retain tiny residuals after extreme values cancel in every input position', () => {
	for (const residual of [1e-100, 3 * Number.MIN_VALUE, -1e-100, -3 * Number.MIN_VALUE]) {
		for (const values of [
			[1e308, -1e308, residual],
			[residual, 1e308, -1e308],
			[1e308, residual, -1e308]
		]) {
			assert.equal(
				aggregateRows(values.map((value) => ({ value })), [{ op: 'avg', field: 'value', as: 'avg' }]).avg,
				residual / values.length
			);
		}
	}
});
