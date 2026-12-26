import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {runInNewContext} from 'node:vm';

test('hiding names clears a tooltip without moving the pointer', () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const code = page.slice(page.indexOf('let hide=true'), page.indexOf('/* ---- asking ---- */'));
  const names = {setAttribute() {}};
  const tip = {className: '', textContent: '', replaceChildren() { this.textContent = ''; }};
  runInNewContext(code, {
    $: id => ({names, tip})[id], now: null, alerts() {}, put() {},
  });
  names.onclick();
  tip.className = 'on';
  tip.textContent = 'Example Computer: private project';
  names.onclick();
  assert.equal(tip.className, '');
  assert.equal(tip.textContent, '');
});
