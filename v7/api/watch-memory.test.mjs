import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {runInNewContext} from 'node:vm';

test('watch keeps fractional memory in the fleet and machine figures', () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const formatting = page.slice(page.indexOf('const num='), page.indexOf('function hash('));
  const words = page.slice(page.indexOf('const inBody='), page.indexOf('const phases='));
  const elements = new Map();
  const element = () => ({
    children: [],
    contains() { return false; },
    style: {},
    classList: {toggle() {}},
    append(...items) { this.children.push(...items); },
    replaceChildren(...items) { this.children = items; },
    insertBefore(item) { this.children.push(item); },
    setAttribute() {},
  });
  const at = '2026-12-01T12:00:00Z';
  const picture = {
    at,
    machines: [{
      id: 'worker', state: 'here', cores: 4, used: 0, running: 0,
      memory: 9 * 2 ** 30 + 2 ** 28, memory_used: 2 ** 28,
      graphics: [{memory: 2 ** 30, memory_used: 2 ** 28}],
    }],
    waiting: {total: 0},
  };
  const rendered = runInNewContext(formatting + words + `
    tell(picture);
    [ $('power').children[2].textContent,
      rows.get('worker').m.t.textContent,
      rows.get('worker').g.t.textContent ].join('|');
  `, {
    picture,
    $: id => {
      if (!elements.has(id)) elements.set(id, element());
      return elements.get(id);
    },
    document: {createElement: element},
    pc: id => id,
    side() {},
    hour() {},
  });
  const fraction = (0.3).toLocaleString();
  const capacity = (9.3).toLocaleString();
  assert.equal(rendered, `${capacity} GB|${fraction} of ${capacity} GB|${fraction} of 1 GB`);
});
