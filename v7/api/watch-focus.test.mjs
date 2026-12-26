import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {runInNewContext} from 'node:vm';

test('a computer moving in the list retains its keyboard focus', () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const code = page.slice(page.indexOf('function pcs('), page.indexOf('const phases='));
  const machine = {id: 'one', state: 'here', cores: 8, graphics: []};
  const other = {id: 'two', state: 'here', cores: 4, graphics: []};
  const document = {};
  function row(machine) {
    const summary = {isConnected: true, focus() { document.activeElement = this; }};
    return {el: {firstChild: summary, classList: {toggle() {}}}, last: machine};
  }
  const first = row(machine), second = row(other);
  const pcs = {
    children: [second.el, first.el],
    contains: element => element === document.activeElement,
    insertBefore(element, before) {
      this.children.splice(this.children.indexOf(element), 1);
      this.children.splice(this.children.indexOf(before), 0, element);
      if (document.activeElement === element.firstChild) document.activeElement = null;
    },
  };
  first.el.firstChild.focus();
  runInNewContext(code + '\npcs({machines: [machine, other]}, 0);', {
    document, machine, other, rows: new Map([['one', first], ['two', second]]),
    $: () => pcs, inBody: () => true, longGone: () => false,
    put() {}, fill() {}, pc() {}, idle() {}, num: String, gb: String, plural: String,
  });
  assert.equal(pcs.children[0], first.el);
  assert.equal(document.activeElement, first.el.firstChild);
});
