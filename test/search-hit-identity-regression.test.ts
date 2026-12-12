import test from 'node:test';
import assert from 'node:assert/strict';
import { createActiveTs, defineModel, MemoryStoreAdapter, Model } from '../src/index.js';
import { createAlgoliaSearchAdapter } from '../src/adapters/search/algolia.js';
import { createElasticsearchSearchAdapter } from '../src/adapters/search/elasticsearch.js';
import { createOpenSearchSearchAdapter } from '../src/adapters/search/opensearch.js';
import { searchHitDocumentIdentity } from '../src/core/search-utils.js';

class Row extends Model<{ id: number | string }> {}
defineModel('hit_identity_row').id('id').attach(Row);
const context = createActiveTs({ stores: { default: new MemoryStoreAdapter() } });
const meta = context.meta(Row);

for (const backend of ['algolia', 'elasticsearch', 'opensearch'] as const) {
	test(`${backend} round-trips physical Datastore root identities and rejects mismatched hits`, async () => {
		const scope = (namespace: string) => JSON.stringify(['project', null, namespace, 'active-ts', null]);
		const scoped = { ...meta, datastoreSearchScope: scope('one'), searchIndexes: [{ name: 'text', fields: ['title'] }] };
		let hit: any;
		const adapter = backend === 'algolia'
			? await createAlgoliaSearchAdapter({ client: {
				async searchSingleIndex() { return { hits: [hit], page: 0, nbPages: 1, nbHits: 1 }; },
				async saveObject(request: any) { hit = { ...request.body }; },
				async deleteObject() {}
			} })
			: await (backend === 'elasticsearch' ? createElasticsearchSearchAdapter : createOpenSearchSearchAdapter)({ client: {
				async search() {
					const response = { hits: { hits: [hit], total: 1 } };
					return backend === 'opensearch' ? { body: response } : response;
				},
				async index(request: any) {
					hit = { _id: request.id, _source: { ...(backend === 'opensearch' ? request.body : request.document) } };
				},
				async delete() {}
			} });
		const row = { id: 1, title: 'needle' };
		await adapter.index(scoped, row.id, row);
		const identity = backend === 'algolia' ? hit.objectID.slice(meta.name.length + 1) : hit._id;
		assert.match(identity, /^datastore:/);
		const search = () => adapter.search(scoped, 'needle', { limit: 1 });
		const result = await search();
		assert.deepEqual(result.list, [row]);
		assert.equal(searchHitDocumentIdentity(result.list[0]), identity);
		await assert.rejects(adapter.search({ ...scoped, datastoreSearchScope: scope('two') }, 'needle', {}));
		const source = backend === 'algolia' ? hit : hit._source;
		source.id = '1';
		await assert.rejects(search());
		delete source.id;
		await assert.rejects(search(), /must include "id"/);
		source.id = 1;
		delete hit[backend === 'algolia' ? 'objectID' : '_id'];
		await assert.rejects(search());
	});

	test(`${backend} validates the canonical physical identity even when the payload includes its id`, async () => {
		let hit: any;
		const adapter = backend === 'algolia'
			? await createAlgoliaSearchAdapter({ client: {
				async searchSingleIndex() { return { hits: [hit], page: 0, nbPages: 1, nbHits: 1 }; },
				async saveObject() {}, async deleteObject() {}
			} })
			: await (backend === 'elasticsearch' ? createElasticsearchSearchAdapter : createOpenSearchSearchAdapter)({ client: {
				async search() {
					const response = { hits: { hits: [hit], total: 1 } };
					return backend === 'opensearch' ? { body: response } : response;
				}, async index() {}, async delete() {}
			} });
		const setHit = (key: unknown, id: unknown) => {
			const row = id === undefined ? {} : { id };
			hit = backend === 'algolia' ? { ...row, objectID: key } : { _source: row, _id: key };
		};
		const key = (value: string) => backend === 'algolia' ? `hit_identity_row:${value}` : value;
		const search = () => adapter.search(meta, '', { native: backend === 'algolia' ? {} : { query: { match_all: {} } } });
		for (const physical of [key('number:2'), key('string:1'), key('number:01'), undefined, 'foreign:number:1']) {
			setHit(physical, 1);
			await assert.rejects(search());
		}
		for (const [physical, id] of [[key('number:1'), 1], [key('string:1'), '1'], [key('number:1'), undefined]] as const) {
			setHit(physical, id);
			assert.deepEqual((await search()).list, [{ id: id ?? 1 }]);
		}
	});
}
