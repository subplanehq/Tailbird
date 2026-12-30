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
W, H, SIZE = 1060, 770, 14.6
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
FILL = BLUE, '#8f8f8f', '#555555'
def bar(x, y, w, i):
    body.append(f'<rect x="{x}" y="{y}" width="{max(2, round(w))}" height="{BH}" rx="1.5" fill="{FILL[i]}"/>')

def show(v):
    return f'{float(f"{v:.3g}"):,.0f}' if v >= 100 else f'{v:.1f}' if v >= 1 else f'{v:.2f}'

SYSTEMS, NAMES = ('tailbird', 'kafka', 'redpanda'), ('tailbird', 'Kafka', 'Redpanda')
def panel(x, y, title, note, more, rows):
    end = text(x, y, title, WHITE)
    body.append(f'<rect x="{x}" y="{y + 10}" width="{end - x:.1f}" height="2" fill="{BLUE}"/>')
    text(x + 484, y, note, BLUE, 13, right=True)
    for n, (label, sub, unit, group, key) in enumerate(rows):
        v = [R[group][s][key] for s in SYSTEMS]
        top = y + 34 + n * 62
        text(x, top + 16, label, WHITE); text(x, top + 34, sub, DIM, 12)
        best = max(v) if more else min(v)
        for i, a in enumerate(v):
            by, w = top + i * 15, BW * a / max(v)
            bar(x + 196, by, w, i)
            text(x + 196 + max(2, round(w)) + 8, by + 10, show(a) + unit, WHITE if a == best else GREY, 12.5, a == best)
        desc.append(f'{title.capitalize()}: {label}, {sub}: ' + ', '.join(f'{s} {show(a)}{unit}' for s, a in zip(NAMES, v)) + '.')

text(28, 44, 'SPEED, WAITING AND MEMORY', WHITE, 16)
lx = 1032 - (3 * 34 + 2 * 24 + width(''.join(NAMES), SIZE))
for i, s in enumerate(NAMES):
    bar(round(lx), 34, 26, i); lx = text(lx + 34, 44, s, BLUE if i == 0 else GREY) + 24
A, B, PER = 28, 548, 'messages per second'
panel(A, 96, 'SPEED, NOT SYNCED', 'longer is better', True, [
    ('One sender', PER, '', 'fast', 'single-1_per_s'),
    ('64 senders', PER, '', 'fast', 'single-64_per_s'),
    ('In batches', PER, '', 'fast', 'batched_per_s'),
    ('Read back', PER, '', 'fast', 'read_per_s')])
panel(B, 96, 'SPEED, SYNCED TO DISK', 'longer is better', True, [
    ('One sender', PER, '', 'synced', 'single-1_per_s'),
    ('64 senders', PER, '', 'synced', 'single-64_per_s'),
    ('In batches', PER, '', 'synced', 'batched_per_s'),
    ('Read back', PER, '', 'synced', 'read_per_s')])
panel(A, 420, 'WAITING', 'shorter is better', False, [
    ('One sender', 'median', ' ms', 'fast', 'single-1_p50_ms'),
    ('64 senders', 'slowest 1%', ' ms', 'fast', 'single-64_p99_ms'),
    ('One sender, synced', 'median', ' ms', 'synced', 'single-1_p50_ms'),
    ('64 senders, synced', 'slowest 1%', ' ms', 'synced', 'single-64_p99_ms')])
panel(B, 420, 'MEMORY', 'shorter is better', False, [
    ('Idle', 'after start', ' MB', 'fast', 'idle_mb'),
    ('Holding 41 MB', '40,000 messages', ' MB', 'fast', 'loaded_mb')])
text(B, 612, 'White marks the best of the three.', GREY, 13)
for i, s in enumerate(('2 cores, 4 GB, 1 copy, 1 KB messages, no TLS.',
                       'Not synced: written to files, and the system',
                       'saves them to disk a little later.',
                       'Synced: on disk before the sender gets its answer.',
                       f'Middle of {R["rounds"]} rounds, all on one laptop.',
                       f'Kafka {R["kafka"].split(":")[1]}, Redpanda {R["redpanda"].split(":v")[1]}, {R["date"]}.')):
    text(B, 636 + i * 20, s, DIM, 13)

(here / 'chart.svg').write_text(f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" aria-labelledby="t d">
<title id="t">tailbird, Kafka and Redpanda compared on speed, waiting time and memory</title>
<desc id="d">{' '.join(desc)}</desc>
<rect width="{W}" height="{H}" rx="6" fill="{BG}"/>
''' + '\n'.join(body) + '\n</svg>\n')
