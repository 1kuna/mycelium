import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {runInNewContext} from 'node:vm';

test('watch presents the single-computer comparison as an estimate', () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const side = page.slice(page.indexOf('function side('), page.indexOf('function story('));
  const batch = {};
  runInNewContext(side + 'side(picture, 0)', {
    picture: {
      waiting: {total: 0, next: []},
      notes: [],
      done: {today: 12, seconds: 120, batch: {jobs: 12, name: 'render', took: 40, computers: 2, alone: 60}},
    },
    $: id => id === 'batch' ? batch : {replaceChildren() {}},
    make() {},
    put: (element, text) => { element.textContent = text; },
    hide: false,
    newsSignature: undefined,
    num: String,
    plural: (n, label) => n + ' ' + label + 's',
    span: n => n + ' seconds',
  });
  assert.equal(batch.textContent,
    '12 runs of render took 40 seconds on 2 computers. At the speeds measured here, the quickest computer would have taken about 60 seconds on its own.');
});
