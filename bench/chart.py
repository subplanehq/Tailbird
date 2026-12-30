"""Draws chart.svg for the README from results.json, which run.py writes.
Needs fonttools and brotli, and the font from npm's @fontsource/dm-mono, unpacked.
Usage: python3 bench/chart.py package/files/dm-mono-latin-400-normal.woff2
Text is outlined, because GitHub shows README images without web fonts."""
import json, sys
from pathlib import Path
from fontTools.ttLib import TTFont
from fontTools.pens.svgPathPen import SVGPathPen
from fontTools.pens.transformPen import TransformPen

here = Path(__file__).resolve().parent
R = json.loads((here / 'results.json').read_text())
BLUE, BG, WHITE, GREY, DIM = '#3b82f6', '#0c0c0c', '#ececec', '#a3a3a3', '#8a8a8a'
FONT = TTFont(sys.argv[1])
CMAP, GLYPHS, EM = FONT.getBestCmap(), FONT.getGlyphSet(), FONT['head'].unitsPerEm
W, H, SIZE = 1060, 520, 14.6
body, desc = [], []

def width(s, size): return len(s) * GLYPHS[CMAP[ord('a')]].width * size / EM

def text(x, y, s, fill, size=SIZE, bold=False, right=False):
    k = size / EM; adv = width('a', size)
    if right: x -= adv * len(s)
    p = SVGPathPen(GLYPHS, ntos=lambda v: f'{v:.1f}'.rstrip('0').rstrip('.'))
    for i, c in enumerate(s):
        GLYPHS[CMAP[ord(c)]].draw(TransformPen(p, (k, 0, 0, -k, x + i * adv, y)))
    stroke = f' stroke="{fill}" stroke-width=".35"' if bold else ''
    body.append(f'<path fill="{fill}"{stroke} d="{p.getCommands()}"/>')
    return x + adv * len(s)

BW, BH = 200, 11
def bar(x, y, w, mode):
    body.append(f'<rect x="{x}" y="{y}" width="{max(2, round(w))}" height="{BH}" rx="1.5" fill="{(BLUE, "#6b6b6b")[mode]}"/>')

def show(v):
    return f'{float(f"{v:.3g}"):,.0f}' if v >= 100 else f'{v:.1f}' if v >= 1 else f'{v:.2f}'

NAMES = 'in memory', '--durable'
def panel(x, y, title, note, more, rows):
    end = text(x, y, title, WHITE); body.append(f'<rect x="{x}" y="{y + 10}" width="{end - x:.1f}" height="2" fill="{BLUE}"/>')
    text(x + 484, y, note, BLUE, 13, right=True)
    for n, (label, sub, unit, key) in enumerate(rows):
        v = [R[mode][key] for mode in ('memory', 'durable')]
        top = y + 34 + n * 52
        text(x, top + 14, label, WHITE); text(x, top + 32, sub, DIM, 12)
        best = max(v) if more else min(v)
        for i, a in enumerate(v):
            by, w = top + 2 + i * 15, BW * a / max(v)
            bar(x + 196, by, w, i)
            text(x + 196 + max(2, round(w)) + 8, by + 10, show(a) + unit, WHITE if a == best else GREY, 12.5, a == best)
        desc.append(f'{label}, {sub}: ' + ', '.join(f'{s} {show(a)}{unit}' for s, a in zip(NAMES, v)) + '.')

text(28, 44, 'SPEED, WAITING AND MEMORY', WHITE, 16)
lx = 1032 - (2 * 34 + 24 + width(''.join(NAMES), SIZE))
for i, s in enumerate(NAMES):
    bar(round(lx), 34, 26, i); lx = text(lx + 34, 44, s, BLUE if i == 0 else GREY) + 24
A, B = 28, 548
panel(A, 96, 'SPEED', 'longer is better', True, [
    ('One sender', 'messages per second', '', 'single-1_per_s'),
    ('64 senders', 'messages per second', '', 'single-64_per_s'),
    ('In batches', 'messages per second', '', 'batched_per_s'),
    ('Read back', 'messages per second', '', 'read_per_s')])
panel(B, 96, 'WAITING', 'shorter is better', False, [
    ('One sender', 'median', ' ms', 'single-1_p50_ms'),
    ('64 senders', 'median', ' ms', 'single-64_p50_ms'),
    ('64 senders', 'slowest 1%', ' ms', 'single-64_p99_ms'),
    ('Start', 'until it answers', ' ms', 'ready_ms')])
panel(A, 376, 'MEMORY', 'shorter is better', False, [
    ('Idle', 'after start', ' MB', 'idle_mb'),
    ('Holding 41 MB', '40,000 messages', ' MB', 'loaded_mb')])
text(B, 410, f'The program is one file of {R["program_mb"]:.1f} MB.', GREY, 13)
for i, s in enumerate(('1 KB messages, one copy, no TLS. Server and load on',
                       f'one Apple M1 Pro, {R["date"]}. In memory, a restart',
                       'loses everything. --durable syncs each write, but a',
                       'restart loses the data once about 2 MB are written.')):
    text(B, 434 + i * 20, s, DIM, 13)

(here / 'chart.svg').write_text(f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" aria-labelledby="t d">
<title id="t">tailbird in memory and with --durable, compared on speed, waiting time and memory</title>
<desc id="d">{' '.join(desc)}</desc>
<rect width="{W}" height="{H}" rx="6" fill="{BG}"/>
''' + '\n'.join(body) + '\n</svg>\n')
