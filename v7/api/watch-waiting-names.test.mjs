import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {runInNewContext} from 'node:vm';

test('overlapping computer names are fully hidden in waiting reasons', () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const code = page.slice(page.indexOf('let hide=true'), page.indexOf("$('names').onclick"));
  const result = runInNewContext(code + `
    pc('one', 'Example', 'darwin');
    pc('two', 'Example Lab', 'linux');
    pc('three', 'Mac 1', 'windows');
    pc('four', 'A+B', 'darwin');
    [
      reason("it's tied to Example Lab, which is full"),
      reason("Example isn't answering"),
      reason("A+B isn't answering"),
    ]
  `);
  assert.deepEqual(Array.from(result), [
    "it's tied to Linux 1, which is full",
    "Mac 1 isn't answering",
    "Mac 2 isn't answering",
  ]);
});
