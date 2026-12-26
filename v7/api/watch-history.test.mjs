import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {runInNewContext} from 'node:vm';

test('the keyboard history control describes the selected sample', () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  assert.match(page, /<input id="historysample" type="range"[^>]+aria-label="History sample"/);
  const code = page.slice(page.indexOf('let hist=[]'), page.indexOf('/* ---- the body ---- */'));
  const element = () => ({
    attributes: new Map(), style: {},
    setAttribute(name, value) { this.attributes.set(name, value); },
  });
  const line = element();
  const plot = {firstChild: {children: [element(), element(), element()], lastChild: line}};
  const input = element();
  const elements = {hour: {}, plot, historysample: input, read: {}, from: {}, hourtitle: {}};
  const picture = {history: [1, 2, 3, 4].map((used, i) => ({t: 10 + 5*i, n: 1, cores: 8, used, waiting: i}))};
  runInNewContext(code + '\nhour(picture);', {
    picture, $: id => elements[id], num: String, clock: String, span: String,
    plural: (n, word) => n + ' ' + word + (n === 1 ? '' : 's'),
    put: (node, text) => { node.textContent = text; },
  });
  assert.equal(input.max, 3);
  input.value = 1;
  input.oninput();
  assert.match(input.attributes.get('aria-valuetext'), /2 of 8 cores busy, 1 computer, 1 waiting/);
  assert.equal(elements.read.textContent, input.attributes.get('aria-valuetext'));
  assert.equal(line.attributes.get('x1'), 1000/3);
});
