import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {runInNewContext} from 'node:vm';

test('Watch keeps queue counts inside a narrow canvas', () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const drawing = page.slice(page.indexOf('function heap('), page.indexOf('function fit('));
  for (const [width, label, naturalWidth] of [
    [240, '0 waiting', 65],
    [320, '123,456 waiting', 115],
  ]) {
    const labels = [];
    const g = {
      fillText(text, x, _y, maxWidth = Infinity) {
        labels.push({text, x, maxWidth});
      },
    };
    runInNewContext(drawing + '\nheap({x: W / 2, y: 62, r: 44}, 0, "", 1, label, "to start");', {
      g, W: width, tall: true, label, ink: {},
    });
    assert.equal(labels[0].text, label);
    assert.ok(labels[0].x + Math.min(naturalWidth, labels[0].maxWidth) <= width,
      `"${label}" extends past a ${width}px canvas`);
  }
});
