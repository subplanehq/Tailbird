"""Draws logo.svg for the README. Same lettering and blue as bench/chart.svg.
Needs: pip install fonttools brotli, and the font from npm's @fontsource/dm-mono, unpacked.
Usage: python3 logo/make.py package/files/dm-mono-latin-400-normal.woff2"""
import sys
from pathlib import Path
from fontTools.ttLib import TTFont
from fontTools.pens.boundsPen import BoundsPen
from fontTools.pens.svgPathPen import SVGPathPen
from fontTools.pens.transformPen import TransformPen

BLUE, SIZE, BOLD = '#3b82f6', 88, 4.4      # BOLD: the outline that makes the letters heavier than Regular
f = TTFont(sys.argv[1])
cmap, glyphs, k = f.getBestCmap(), f.getGlyphSet(), SIZE / f['head'].unitsPerEm
adv = glyphs[cmap[ord('a')]].width * k
bounds, path = BoundsPen(glyphs), SVGPathPen(glyphs, ntos=lambda v: f'{v:.2f}'.rstrip('0').rstrip('.'))
for i, c in enumerate('tailbird'):
    for pen in bounds, path:
        glyphs[cmap[ord(c)]].draw(TransformPen(pen, (k, 0, 0, -k, i * adv, 0)))
x0, y0, x1, y1 = bounds.bounds
pad = BOLD / 2 + 1
x, y, w, h = x0 - pad, y0 - pad, x1 - x0 + 2 * pad, y1 - y0 + 2 * pad
(Path(__file__).resolve().parent / 'logo.svg').write_text(f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="{x:.1f} {y:.1f} {w:.1f} {h:.1f}" width="{w*2:.0f}" height="{h*2:.0f}" role="img" aria-label="tailbird">
<path fill="{BLUE}" stroke="{BLUE}" stroke-width="{BOLD}" stroke-linejoin="round" d="{path.getCommands()}"/>
</svg>
''')
