import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';

const luminance = hex => {
  const [r, g, b] = hex.match(/../g).map(channel => {
    const level = parseInt(channel, 16) / 255;
    return level <= 0.04045 ? level / 12.92 : ((level + 0.055) / 1.055) ** 2.4;
  });
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
};

test('Watch connection notices meet normal-text contrast in light and dark', () => {
  const page = readFileSync(new URL('./watch.html', import.meta.url), 'utf8');
  const [, textColor] = page.match(/\.lost\{[^}]*color:var\(--([\w-]+)\)/);
  const palettes = [...page.matchAll(/:root\{([^}]+)\}/g)];
  assert.equal(palettes.length, 2);
  for (const [, palette] of palettes) {
    const value = key => luminance(palette.match(new RegExp(`--${key}:#([a-f0-9]{6})`))[1]);
    const levels = [value('ground'), value(textColor)].sort((a, b) => a - b);
    const contrast = (levels[1] + 0.05) / (levels[0] + 0.05);
    assert.ok(contrast >= 4.5, `Connection text contrast is ${contrast.toFixed(2)}:1`);
  }
});
