"""Draws chart.svg for the README from results.json, which run.py writes.
Needs fonttools and brotli, and the font from npm's @fontsource/dm-mono, unpacked.
Usage: python3 bench/chart.py package/files/dm-mono-latin-400-normal.woff2
Text is outlined, because GitHub shows README images without web fonts."""
import json, math, random, sys
from pathlib import Path
from fontTools.ttLib import TTFont
from fontTools.pens.svgPathPen import SVGPathPen
from fontTools.pens.transformPen import TransformPen

here = Path(__file__).resolve().parent
R = json.loads((here / 'results.json').read_text())
RED, BG, WHITE, GREY, DIM = '#d13d47', '#0c0c0c', '#ececec', '#a3a3a3', '#8a8a8a'
FONT = TTFont(sys.argv[1])
CMAP, GLYPHS, EM = FONT.getBestCmap(), FONT.getGlyphSet(), FONT['head'].unitsPerEm
W, H, SIZE = 1060, 520, 14.6
random.seed(7)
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

def rough(x, y, w, h, j):
    n = max(4, int(w / 9)); r = lambda: random.uniform(-j, j)
    top = [(x + w * i / n + (r() if 0 < i < n else 0), y + r()) for i in range(n + 1)]
    bot = [(x + w * i / n, y + h + r()) for i in range(n, -1, -1)]
    body.append(f'<polygon fill="{RED}" points="{" ".join(f"{a:.1f},{b:.1f}" for a, b in top + bot)}"/>')

BAYER = [[0,8,2,10],[12,4,14,6],[3,11,1,9],[15,7,13,5]]
BW, BH = 200, 11
def bar(x, y, w, mode, seed=0):
    w = max(2, round(w))
    if mode == 1: body.append(f'<rect x="{x}" y="{y}" width="{w}" height="{BH}" fill="#858585"/>'); return
    d = ''
    for j in range(BH):
        run = None
        for i in range(w + 1):
            v = .74 + .2 * math.sin(i / 17 + j / 5 + seed * 2.1) + .2 * math.sin(i / 9 - j / 4 + seed) + max(0, i - w + 7) / 10
            on = i < w and v > (BAYER[j % 4][i % 4] + .5) / 16
            if on and run is None: run = i
            if not on and run is not None: d += f'M{x+run} {y+j}h{i-run}v1h{run-i}z'; run = None
    body.append(f'<path fill="{RED}" shape-rendering="crispEdges" d="{d}"/>')

def show(v):
    return f'{float(f"{v:.3g}"):,.0f}' if v >= 100 else f'{v:.1f}' if v >= 1 else f'{v:.2f}'

NAMES = 'in memory', '--durable'
def panel(x, y, title, note, more, rows):
    end = text(x, y, title, WHITE); rough(x, y + 10, end - x, 2.4, .7)
    text(x + 484, y, note, RED, 13, right=True)
    for n, (label, sub, unit, key) in enumerate(rows):
        v = [R[mode][key] for mode in ('memory', 'durable')]
        top = y + 34 + n * 52
        text(x, top + 14, label, WHITE); text(x, top + 32, sub, DIM, 12)
        best = max(v) if more else min(v)
        for i, a in enumerate(v):
            by, w = top + 2 + i * 15, BW * a / max(v)
            bar(x + 196, by, w, i, n + x)
            text(x + 196 + max(2, round(w)) + 8, by + 10, show(a) + unit, WHITE if a == best else GREY, 12.5, a == best)
        desc.append(f'{label}, {sub}: ' + ', '.join(f'{s} {show(a)}{unit}' for s, a in zip(NAMES, v)) + '.')

text(28, 44, 'SPEED, WAITING AND MEMORY', WHITE, 16)
lx = 1032 - (2 * 34 + 24 + width(''.join(NAMES), SIZE))
for i, s in enumerate(NAMES):
    bar(round(lx), 34, 26, i, 2); lx = text(lx + 34, 44, s, RED if i == 0 else GREY) + 24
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
