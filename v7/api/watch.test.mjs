import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {createContext, runInContext} from 'node:vm';

test('a failed response body is fetched again with the last applied ETag', async () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const polling = page.slice(page.indexOf('let now=null,tag='), page.indexOf('/* what the queue wants'));
  const lost = {hidden: true};
  const shown = [];
  const requested = [];
  let etag = '"old"';
  let snapshot = {waiting: 1};
  let bodyFails = false;
  const context = createContext({
    document: {hidden: false, addEventListener() {}},
    clearTimeout() {},
    setTimeout() {},
    fetch: async (_url, {headers}) => {
      const sent = headers['If-None-Match'];
      requested.push(sent);
      if (!bodyFails && sent === etag) return {status: 304};
      return {
        status: 200,
        headers: new Map([['ETag', etag]]),
        async json() {
          if (bodyFails) throw new Error('response body interrupted');
          return snapshot;
        },
      };
    },
    $: () => lost,
    span: n => String(n),
    put: (element, text) => { element.textContent = text; },
    take: picture => shown.push(picture),
  });
  runInContext(polling, context);
  const refresh = () => runInContext('ask()', context);
  await refresh();
  etag = '"new"';
  snapshot = {waiting: 2};
  bodyFails = true;
  await refresh();
  assert.equal(lost.hidden, false);
  assert.deepEqual(shown, [{waiting: 1}]);
  bodyFails = false;
  await refresh();
  assert.deepEqual(requested, [undefined, '"old"', '"old"']);
  assert.deepEqual(shown, [{waiting: 1}, {waiting: 2}]);
  assert.equal(lost.hidden, true);
  await refresh();
  assert.equal(requested.at(-1), '"new"');
  assert.equal(shown.length, 2);
});
