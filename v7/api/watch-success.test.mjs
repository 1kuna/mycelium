import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {runInNewContext} from 'node:vm';

test('watch labels the counts from accepted runs as successful', () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const words = page.slice(page.indexOf('const inBody='), page.indexOf('function story('));
  const elements = new Map();
  runInNewContext(words + 'tell(picture)', {
    picture: {
      at: '2026-01-01T00:00:00Z',
      machines: [],
      waiting: {total: 0, next: []},
      notes: [],
      done: {today: 2, seconds: 15},
    },
    $: id => {
      if (!elements.has(id)) {
        elements.set(id, {
          children: [],
          contains() { return false; },
          replaceChildren(...children) { this.children = children; },
          append(...children) { this.children.push(...children); },
          setAttribute() {},
        });
      }
      return elements.get(id);
    },
    make: (_tag, _class, text) => text,
    put: (element, text) => { element.textContent = text; },
    hour() {},
    document: {activeElement: null},
    newsSignature: undefined,
    hide: true,
    num: String,
    plural: (n, label) => n + ' ' + label + (n === 1 ? '' : 's'),
    span: n => n + ' seconds',
  });
  assert.equal(elements.get('flow').children.join(''), '0 running, 0 waiting, 2 succeeded in the last day.');
  assert.equal(elements.get('did').textContent, '2 successful runs in the last day: 15 seconds of running time.');
});
