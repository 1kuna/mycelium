import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {createContext, runInContext} from 'node:vm';

test('history draws a gap and reports an unknown CPU reading', () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const source = page.slice(page.indexOf('let hist=[]'), page.indexOf("$('plot').onpointerleave"));
  const nodes = new Map();
  const node = () => ({
    style: {},
    attrs: new Map(),
    setAttribute(key, value) { this.attrs.set(key, value); },
  });
  const lines = Array.from({length: 4}, node);
  const plot = {
    firstChild: {children: lines, lastChild: lines[3]},
    getBoundingClientRect: () => ({left: 0, width: 100}),
  };
  nodes.set('plot', plot);
  const context = createContext({
    $: id => {
      if (!nodes.has(id)) nodes.set(id, node());
      return nodes.get(id);
    },
    put: (el, value) => { el.textContent = value; },
    clock: String, span: String, num: String,
    plural: (n, label) => n + ' ' + label,
    picture: {history: [2, null, 4, 0].map((used, t) => ({t, used, cores: 8, waiting: 0, n: 1}))},
  });
  runInContext(source + '\nhour(picture);', context);
  assert.equal(lines[1].attrs.get('d'), 'M0.0 100V76.5H333.3V100H0.0ZM666.7 100V53.0H1000.0V100.0V100H666.7Z');
  plot.onpointermove({clientX: 33});
  assert.match(nodes.get('read').textContent, /processor use not measured/);
  plot.onpointermove({clientX: 100});
  assert.match(nodes.get('read').textContent, /0 of 8 core busy/);
});
