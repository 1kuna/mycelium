import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {runInNewContext} from 'node:vm';

test('watch does not promise a handoff before it observes one', () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const story = page.slice(page.indexOf('function story('), page.indexOf('let hist='));
  const context = {
    now: {machines: []},
    pc: () => 'Computer 1',
    num: String,
    plural: (n, label) => n + ' ' + label + (n === 1 ? '' : 's'),
    note: {kind: 'quiet', machine: 'm1', jobs: 2, moved: 0},
  };

  assert.equal(runInNewContext(story + 'story(note)', context),
    'Computer 1 stopped answering. The queue last saw 2 jobs on it.');
  delete context.note.moved; // Older queues omit a zero handoff count.
  assert.equal(runInNewContext(story + 'story(note)', context),
    'Computer 1 stopped answering. The queue last saw 2 jobs on it.');
  context.note.moved = 1;
  assert.equal(runInNewContext(story + 'story(note)', context),
    'Computer 1 stopped answering. 1 of its 2 jobs finished or picked up by the others so far.');
});
