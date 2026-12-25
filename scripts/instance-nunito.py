"""Bake the receiver's Nunito Sans axes into two static faces.

Usage: uv run --with fonttools python scripts/instance-nunito.py /path/to/NunitoSans-variable.ttf
Source: https://github.com/google/fonts/tree/main/ofl/nunitosans
"""
from pathlib import Path
import sys

from fontTools.ttLib import TTFont
from fontTools.varLib.instancer import instantiateVariableFont

out = Path(__file__).resolve().parents[1] / 'assets' / 'fonts'
for style, weight in [('Regular', 400), ('Bold', 800)]:
    axes = dict(YTLC=540, wght=weight, wdth=100, opsz=12)
    face = instantiateVariableFont(TTFont(sys.argv[1]), axes)
    # Use a distinct family to avoid matching an installed face at default YTLC.
    family = 'AirLoad Nunito Sans 540'
    names = {1:family, 2:style, 4:f'{family} {style}', 6:f'AirLoadNunito540-{style}',
             16:family, 17:style}
    for name_id, value in names.items():
        face["name"].setName(value, name_id, 3, 1, 1033)
    for record in face['name'].names:
        if record.nameID in names:
            record.string = names[record.nameID].encode(record.getEncoding())
    assert 'fvar' not in face and face['OS/2'].usWeightClass == weight
    face.save(out / f'NunitoSans540-{style}.ttf')
