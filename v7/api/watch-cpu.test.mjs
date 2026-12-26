import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {createContext, runInContext} from 'node:vm';

test('watch does not count unmeasured processors as idle', () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const source = page.slice(page.indexOf('const inBody='), page.indexOf('const idle='));
  const elements = new Map();
  const element = (textContent = '') => ({
    textContent,
    replaceChildren(...items) { this.textContent = ''; this.append(...items); },
    append(...items) { this.textContent += items.map(i => i.textContent ?? i).join(''); },
    setAttribute() {},
  });
  const context = createContext({
    $: id => {
      if (!elements.has(id)) elements.set(id, element());
      return elements.get(id);
    },
    pc() {}, pcs() {}, side() {}, hour() {},
    make: (_tag, _class, value) => element(value),
    put: (el, value) => { el.textContent = value; },
    count: String, num: String, gb: String,
    plural: (n, unit) => n + ' ' + unit + (n === 1 ? '' : 's'),
    share: n => Math.round(n * 100) + '%',
    picture: {at: '2027-01-01T00:00:00Z', machines: [], waiting: {total: 0}},
  });
  runInContext(source, context);
  const unmeasured = {state: 'here', cores: 8, memory: 0, running: 0};
  const busy = {...unmeasured, used: 8};
  const read = machines => {
    context.picture.machines = machines;
    runInContext('tell(picture)', context);
    return elements.get('power').textContent;
  };
  assert.match(read([unmeasured]), /processor use not measured/i);
  assert.match(read([unmeasured, busy]), /100% of measured processors busy now/);
  assert.match(read([busy]), /100% of the processors busy now/);
});
