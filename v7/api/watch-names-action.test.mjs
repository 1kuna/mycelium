import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';

test('the names control describes its next action without a pressed state', () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const button = page.match(/<button id="names"[^>]*>Show names<\/button>/)?.[0];
  assert.ok(button);
  assert.doesNotMatch(button, /aria-pressed/);
  assert.doesNotMatch(page, /\$\('names'\)\.setAttribute\('aria-pressed'/);
});
