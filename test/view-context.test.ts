import test from 'node:test';
import assert from 'node:assert/strict';
import {
	ActiveTsConfigurationError, MemoryStoreAdapter, Model, clearDefaultContext,
	createActiveTs, createViewContext, defineModel, defineTypedView,
	getCurrentDefaultContext, setDefaultContext
} from '../src/index.js';

type Row = { id: number; owner: string };
class Note extends Model<Row> {}
const label = defineTypedView<Row>()({
	name: 'label',
	resolve: async ({ data, viewer }) => `${data.owner} for ${String(viewer)}`,
	parse: (value) => String(value).toUpperCase()
});
defineModel<Row>('note').id('id')
	.policy(label.name, ({ data, viewer }) => data.owner === viewer)
	.view(label)
	.attach(Note);

test('overlapping view contexts keep separate metadata and explicit viewers', async () => {
	const first = createViewContext(), second = createViewContext();
	assert.notEqual(first, second);
	assert.notEqual(first.meta(Note), second.meta(Note));
	const a = new Note({ id: 1, owner: 'Ada' }, first);
	const b = new Note({ id: 1, owner: 'Lin' }, second);
	const read = async (note: Note, viewer: string) =>
		await note.can(label.name, viewer) ? note.view(label, viewer) : null;
	assert.deepEqual(
		await Promise.all([read(a, 'Ada'), read(b, 'Lin'), read(b, 'Ada')]),
		['ADA FOR ADA', 'LIN FOR LIN', null]
	);
	// As with a store-backed model, the caller decides when to check a policy.
	assert.equal(await b.view(label, 'Ada'), 'LIN FOR ADA');
	await assert.rejects(a.can('unknown'), ActiveTsConfigurationError);
});

test('a view context never falls back to the default store', async t => {
	const previous = getCurrentDefaultContext();
	t.after(() => previous ? setDefaultContext(previous) : clearDefaultContext());
	const ambient = createActiveTs({ stores: { default: new MemoryStoreAdapter() } });
	setDefaultContext(ambient);
	const context = createViewContext();
	const Bound = Note.use(context);
	const missing = { name: ActiveTsConfigurationError.name, message: /Store adapter "default" is not registered/ };
	assert.equal(getCurrentDefaultContext(), ambient);
	await assert.rejects(Bound.find(1).load(), missing);
	await assert.rejects(Bound.query().load(), missing);
	await assert.rejects(Bound.create({ id: 1, owner: 'Ada' }), missing);
	await assert.rejects(new Note({ id: 1, owner: 'Ada' }, context).save(), /not loaded or created by active-ts/);
	await assert.rejects(context.transaction(async () => assert.fail('unexpected transaction')), missing);
	assert.throws(() => createActiveTs({ stores: {} }), ActiveTsConfigurationError);
});
