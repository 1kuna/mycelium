import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {createContext, runInContext} from 'node:vm';

test('refreshing an unchanged update does not rewrite the live region', () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const code = page.slice(page.search(/^(?:let newsSignature;\n)?function side\(/m), page.indexOf('function story('));
  let writes = 0;
  const nodes = {
    why: {replaceChildren() {}},
    news: {replaceChildren() { writes++; }},
    didbox: {},
  };
  const picture = {waiting: {total: 0, next: []}, notes: [{at: '2026-12-26T12:00:00Z', name: 'Mac 1'}]};
  const context = createContext({
    picture, $: id => nodes[id], put() {}, hide: false,
    make: () => ({prepend() {}}), story: note => note.name, clock: String,
  });
  runInContext(code + '\nside(picture); side(picture);', context);
  assert.equal(writes, 1);
  picture.notes[0].name = 'Example Mac';
  runInContext('side(picture);', context);
  assert.equal(writes, 2, 'a changed story still reaches the live region');
});
