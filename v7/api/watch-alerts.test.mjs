import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {createContext, runInContext} from 'node:vm';

test('Watch displays the alert groups returned by the status API', async () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const polling = page.slice(page.indexOf('/* what the queue wants'), page.indexOf('/* ---- the words'));
  const box = {};
  const list = {replaceChildren(...rows) { this.rows = rows; }};
  const since = '2026-11-01T06:30:00Z';
  const context = createContext({
    document: {hidden: false},
    setInterval() {},
    fetch: async () => ({
      ok: true,
      json: async () => ({
        alert_groups: [{text: 'Worker A is silent', since}, {text: 'Worker B is silent', since}],
      }),
    }),
    $: id => id === 'alertbox' ? box : list,
    make: (_tag, _class, text) => text,
    plural: (n, word) => n + ' ' + word + (n === 1 ? '' : 's'),
  });
  runInContext('let hide = true;\n' + polling, context);
  await runInContext('askAlerts()', context);
  assert.equal(box.hidden, false);
  assert.deepEqual(list.rows, ['2 alerts. Show names to read them.']);
  runInContext('hide = false; alerts()', context);
  assert.deepEqual(list.rows.map(row => row.split(' (since ')[0]), ['Worker A is silent', 'Worker B is silent']);
});
