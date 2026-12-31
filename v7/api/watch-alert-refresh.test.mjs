import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {createContext, runInContext} from 'node:vm';

test('Watch displays alert groups and recovers after failed refreshes', async () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const polling = page.slice(page.indexOf('/* what the queue wants'), page.indexOf('/* ---- the words'));
  const box = {};
  const list = {replaceChildren(...rows) { this.rows = rows; }};
  let response = {ok: false, status: 500};
  const context = createContext({
    document: {hidden: false},
    setInterval() {},
    fetch: async () => response,
    $: id => id === 'alertbox' ? box : list,
    make: (_tag, _class, text) => text,
    plural: (n, word) => n + ' ' + word + (n === 1 ? '' : 's'),
  });
  const refresh = () => runInContext('askAlerts()', context);
  runInContext('let hide = true;\n' + polling, context);
  await refresh();
  assert.equal(box.hidden, false);
  assert.deepEqual(list.rows, ['Alerts could not be read.']);

  const since = '2026-11-01T06:30:00Z';
  const alertGroups = [{text: 'Worker A is silent', since}, {text: 'Worker B is silent', since}];
  response = {ok: true, json: async () => ({alert_groups: alertGroups})};
  await refresh();
  assert.equal(box.hidden, false);
  assert.deepEqual(list.rows, ['2 alerts. Show names to read them.']);
  runInContext('hide = false; alerts()', context);
  assert.deepEqual(list.rows.map(row => row.split(' (since ')[0]), ['Worker A is silent', 'Worker B is silent']);
  runInContext('hide = true; alerts()', context);

  response = {ok: true, json: async () => ({alert_groups: alertGroups.slice(0, 1)})};
  await refresh();
  const summary = '1 alert. Show names to read it.';
  assert.deepEqual(list.rows, [summary]);

  response = {ok: true, json: async () => { throw new SyntaxError('incomplete reply'); }};
  await refresh();
  assert.deepEqual(list.rows, ['Alerts could not be read. Showing the last alerts.', summary]);

  response = {ok: true, json: async () => ({alert_groups: [null]})};
  await refresh();
  assert.deepEqual(list.rows, ['Alerts could not be read. Showing the last alerts.', summary]);

  response = {ok: true, json: async () => ({})};
  await refresh();
  assert.equal(box.hidden, true);
  assert.deepEqual(list.rows, []);
});
