import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';

const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
const start = page.indexOf('  const order=', page.indexOf('function pcs('));
const end = page.indexOf('  list.forEach(', start);
const select = new Function('p', 'at', 'inBody', 'longGone', page.slice(start, end) + 'return list;');

test('the computer list counts present machines once per refresh', () => {
  const at = Date.parse('2026-01-01T12:00:00Z');
  const old = '2026-01-01T10:00:00Z';
  const present = {id: 'present', state: 'here', cores: 8};
  const recent = {id: 'recent', state: 'quiet', seen: '2026-01-01T11:59:00Z'};
  const departed = Array.from({length: 512}, (_, i) => ({
    id: String(i).padStart(3, '0'), state: 'quiet', seen: old,
  }));
  let calls = 0;
  const inBody = machine => {
    calls++;
    return machine.state === 'here' || machine.state === 'leaving';
  };
  const longGone = (machine, at) => !inBody(machine) && at - Date.parse(machine.seen) > 600000;
  const machines = [present, recent, ...departed];
  assert.deepEqual(select({machines}, at, inBody, longGone), [present, recent, ...departed.slice(0, 3)]);
  assert.ok(calls < machines.length * 20, `machine state checked ${calls} times`);
});
