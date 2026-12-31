import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {createContext, runInContext} from 'node:vm';

test('Watch ignores replies from before a newer refresh', async () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const polling = page.slice(page.indexOf('let now=null,tag='), page.indexOf('function alerts()'));
  const shown = [];
  const requests = [];
  const timers = [];
  const lost = {hidden: true};
  const document = {hidden: false, addEventListener(_event, handler) { this.onVisibility = handler; }};
  const context = createContext({
    document,
    clearTimeout() {},
    setTimeout(callback) { timers.push(callback); },
    fetch: () => new Promise(resolve => requests.push(resolve)),
    $: () => lost,
    take: picture => shown.push(picture),
    alerts() {},
    wake() {},
    put: (el, text) => { el.textContent = text; },
  });
  runInContext(polling, context);
  const oldWatch = runInContext('ask()', context);
  const oldAlerts = runInContext('askAlerts()', context);
  let finishOldBody;
  requests[0]({status: 200, headers: new Map([['ETag', '"old"']]), json: () => new Promise(resolve => { finishOldBody = resolve; })});
  await new Promise(resolve => setImmediate(resolve));

  document.hidden = true;
  document.onVisibility();
  document.hidden = false;
  document.onVisibility();
  requests[2]({status: 200, headers: new Map([['ETag', '"new"']]), json: async () => ({waiting: 2})});
  requests[3]({ok: true, json: async () => ({alert_groups: [{text: 'current'}]})});
  await new Promise(resolve => setImmediate(resolve));

  finishOldBody({waiting: 1});
  requests[1]({ok: true, json: async () => ({alert_groups: [{text: 'obsolete'}]})});
  await Promise.all([oldWatch, oldAlerts]);

  assert.deepEqual(shown, [{waiting: 2}]);
  assert.equal(runInContext('tag', context), '"new"');
  assert.equal(runInContext('wrong[0].text', context), 'current');
  assert.equal(timers.length, 1);
  assert.equal(lost.hidden, true);
});
