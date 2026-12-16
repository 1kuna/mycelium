#!/usr/bin/env python3
"""Render the app icons from assets/logo with a headless Chromium browser.

assets/logo/mark.svg is the monochrome mark (currentColor only) for the
Windows tray and the macOS menu bar; assets/logo/app.svg is the full-colour
app icon. Replacing those two files changes the logo everywhere.

  windows: app.ico, tray-light.ico (dark mark for light taskbars),
           tray-dark.ico (light mark for dark taskbars), installer-dialog.png
           and installer-banner.png (WiX dialog art)
  mac:     AppIcon.icns
"""
import argparse
import os
from pathlib import Path
import shutil
import struct
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
LOGO = ROOT / 'assets' / 'logo'
ICO_SIZES = (16, 20, 24, 32, 40, 48, 64, 128, 256)
TRAY_SIZES = (16, 20, 24, 32, 40, 48, 64)


def browser():
    found = [os.environ.get('MYCE_BROWSER', ''),
             '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
             '/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge',
             r'C:\Program Files\Google\Chrome\Application\chrome.exe',
             r'C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe',
             r'C:\Program Files\Microsoft\Edge\Application\msedge.exe',
             shutil.which('chromium') or '', shutil.which('google-chrome') or '']
    for path in found:
        if path and Path(path).is_file():
            return path
    sys.exit('build-icons: install Chrome or Edge, or set MYCE_BROWSER')


def render(exe, svg, size, color, out, work):
    """Draws svg at size x size on a transparent background."""
    page = work / f'{out.stem}.html'
    page.write_text(
        '<!doctype html><html><body style="margin:0;background:transparent">'
        f'<div style="width:{size}px;height:{size}px;color:{color}">'
        + svg.replace('<svg ', f'<svg width="{size}" height="{size}" ', 1)
        + '</div></body></html>', encoding='utf-8')
    subprocess.run([exe, '--headless=new', '--disable-gpu', '--hide-scrollbars', '--no-first-run',
                    f'--user-data-dir={work / "profile"}', '--force-device-scale-factor=1',
                    '--default-background-color=00000000', f'--window-size={size},{size}',
                    f'--screenshot={out}', page.as_uri()],
                   check=True, capture_output=True, timeout=120)
    png = out.read_bytes()
    width, height = struct.unpack('>II', png[16:24])
    if (width, height) != (size, size):
        sys.exit(f'build-icons: {out.name} rendered {width}x{height}, wanted {size}')
    return png


def ico(pngs):
    """An ICO holding PNG images, which Windows reads at every size."""
    head = struct.pack('<HHH', 0, 1, len(pngs))
    offset = 6 + 16 * len(pngs)
    entries, data = b'', b''
    for size, png in pngs:
        dim = 0 if size >= 256 else size
        entries += struct.pack('<BBBBHHII', dim, dim, 0, 0, 1, 32, len(png), offset + len(data))
        data += png
    return head + entries + data


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('platform', choices=('windows', 'mac'))
    p.add_argument('--out', required=True, type=Path)
    a = p.parse_args()
    exe = browser()
    mark = (LOGO / 'mark.svg').read_text(encoding='utf-8')
    app = (LOGO / 'app.svg').read_text(encoding='utf-8')
    a.out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='myce-icons-') as tmp:
        work = Path(tmp)
        if a.platform == 'windows':
            def icon(svg, sizes, color, name):
                pngs = [(n, render(exe, svg, n, color, work / f'{name}-{n}.png', work)) for n in sizes]
                (a.out / f'{name}.ico').write_bytes(ico(pngs))
            icon(app, ICO_SIZES, 'black', 'app')
            icon(mark, TRAY_SIZES, '#1b1b1b', 'tray-light')
            icon(mark, TRAY_SIZES, '#ffffff', 'tray-dark')
            # WiX dialog art: the left panel of Welcome and Finish, and the
            # banner of the other pages. The build converts them to BMP.
            for name, w, h, html in (
                    ('installer-dialog', 493, 312,
                     f'<div style="width:164px;height:312px;background:#f3f3f3;display:grid;place-items:center">'
                     f'<div style="width:96px;height:96px">{app}</div></div>'),
                    ('installer-banner', 493, 58,
                     f'<div style="width:493px;height:58px;background:#fff;position:relative">'
                     f'<div style="position:absolute;right:10px;top:7px;width:44px;height:44px">{app}</div></div>')):
                page = work / f'{name}.html'
                page.write_text('<!doctype html><html><body style="margin:0;background:#fff">'
                                + html.replace('<svg ', '<svg width="100%" height="100%" ') + '</body></html>', encoding='utf-8')
                subprocess.run([exe, '--headless=new', '--disable-gpu', '--hide-scrollbars', '--no-first-run',
                                f'--user-data-dir={work / "profile"}', '--force-device-scale-factor=1',
                                f'--window-size={w},{h}', f'--screenshot={a.out / (name + ".png")}', page.as_uri()],
                               check=True, capture_output=True, timeout=120)
        else:
            iconset = work / 'AppIcon.iconset'
            iconset.mkdir()
            for n in (16, 32, 128, 256, 512):
                render(exe, app, n, 'black', iconset / f'icon_{n}x{n}.png', work)
                render(exe, app, n * 2, 'black', iconset / f'icon_{n}x{n}@2x.png', work)
            subprocess.run(['iconutil', '-c', 'icns', '-o', str(a.out / 'AppIcon.icns'), str(iconset)], check=True)
    for f in sorted(a.out.iterdir()):
        print(f.name, f.stat().st_size)


if __name__ == '__main__':
    main()
