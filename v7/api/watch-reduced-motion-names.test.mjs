import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {runInNewContext} from 'node:vm';

test('changing name visibility clears the tooltip and repaints the queue picture', () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const names = {};
  const tip = {replaceChildren() { this.textContent = ''; }};
  const shown = [];
  const painted = [];
  const context = {
    $: id => ({names, tip})[id],
    now: {},
    put: (element, text) => { element.textContent = text; },
    alerts() {},
    tell: () => shown.push(names.textContent),
    wake: () => painted.push(names.textContent),
  };
  runInNewContext(page.slice(page.indexOf('let hide=true;'), page.indexOf('/* ---- asking ---- */')), context);
  names.onclick();
  tip.className = 'on';
  tip.textContent = 'Example Computer: private project';
  names.onclick();
  assert.equal(tip.className, '');
  assert.equal(tip.textContent, '');
  assert.deepEqual(shown, ['Hide names', 'Show names']);
  assert.deepEqual(painted, shown);
});
