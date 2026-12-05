"""Recognize copies of catalog photos after messaging apps recompress them."""
import base64
import binascii
import io
from functools import lru_cache
from heapq import nsmallest, nlargest
from pathlib import Path

from PIL import Image, ImageChops, ImageOps, ImageStat

from . import image_match_cache
from .inbound_media import MAX_BYTES


SIDE = 96
TILE = SIDE // 4
MAX_PIXELS = 24_000_000


def _picture(source):
    with Image.open(source) as image:
        if image.width * image.height > MAX_PIXELS or getattr(image, 'is_animated', False):
            return None
        image = ImageOps.exif_transpose(image)
        if min(image.size) < SIDE:
            return None
        return image.convert('RGB')


@lru_cache(maxsize=512)
def _catalog_thumbnail(path, modified_ns, size):
    photo = _picture(path)
    if not photo:
        return None
    return (
        photo.width / photo.height,
        photo.resize((SIDE, SIDE), Image.Resampling.LANCZOS),
        image_match_cache.compute_dhash(photo),
    )


def _same_photo(customer, catalog):
    ratio, photo = customer
    reference_ratio, reference = catalog[0], catalog[1]
    if abs(ratio / reference_ratio - 1) > 0.015:
        return False
    difference = ImageChops.difference(photo, reference)
    if difference.getbbox() is None:
        return True
    # Require very small changes across the image and within each region.
    # A different garment, new crop or recolored photo goes to normal vision.
    if max(ImageStat.Stat(difference).rms) > 3.0 or max(ImageStat.Stat(reference).stddev) < 8:
        return False
    return all(
        max(ImageStat.Stat(difference.crop((x, y, x + TILE, y + TILE))).rms) <= 8.0
        for y in range(0, SIDE, TILE) for x in range(0, SIDE, TILE)
    )


def _dhash_same_photo(customer, cust_dhash, catalog):
    """Match recompressed FB/IG copies of the exact same catalog photo locally (0 tokens)."""
    ratio, photo = customer
    reference_ratio, reference, ref_dhash = catalog
    if abs(ratio / reference_ratio - 1) > 0.025:
        return False
    if image_match_cache.hamming_distance(cust_dhash, ref_dhash) > 2:
        return False
    if max(ImageStat.Stat(reference).stddev) < 12:
        return False
    margin = 6
    box = (margin, margin, SIDE - margin, SIDE - margin)
    diff = ImageChops.difference(photo.crop(box), reference.crop(box))
    return max(ImageStat.Stat(diff).rms) <= 5.0


def _screenshot_match(picture, screen, catalog):
    """Locate a catalog photo in a post, including two-column color collages."""
    ratio, reference = catalog[0], catalog[1]
    if max(ImageStat.Stat(reference).stddev) < 16:
        return False
    width, height = screen.size
    pixels = screen.load()
    points = [(x, y, reference.getpixel((round(x * SIDE), round(y * SIDE))))
              for y in (.20, .38, .56, .74) for x in (.23, .5, .77)]

    def score(left, top, w, h):
        total = 0
        for x, y, expected in points:
            seen = pixels[left + round(x * w), top + round(y * h)]
            total += sum(abs(a - b) for a, b in zip(seen, expected))
        return total

    def windows():
        widths = list(range(width, int(width * .84), -6))
        widths += [round(width * factor) for factor in (.76, .68, .50, .48, .46, .44, .42, .40, .38)]
        for w in dict.fromkeys(widths):
            h = round(w / ratio)
            if not width * .18 <= h <= height * .90:
                continue
            lefts = {(width - w) // 2} if w > width * .6 else {
                0, width // 2, (width - 2 * w) // 2, width // 2 - w,
                round(width * .08), round(width * .12), round(width * .54),
            }
            for left in sorted(x for x in lefts if 0 <= x <= width - w):
                for top in range(0, height - h + 1, 4):
                    yield score(left, top, w, h), left, top, w

    def refined(coarse):
        for _, left, top, w in coarse:
            for new_width in range(w - 2, min(width, w + 2) + 1):
                h = round(new_width / ratio)
                for x in range(max(0, left - 2), min(width - new_width, left + 2) + 1):
                    for y in range(max(0, top - 3), min(height - h, top + 3) + 1):
                        yield score(x, y, new_width, h), x, y, new_width, h

    scale = picture.width / width
    margin = 7
    interior = (margin, margin, SIDE - margin, SIDE - margin)
    expected = reference.crop(interior)
    original = picture.load()

    def boundary(position, start, end, *, horizontal):
        radius = round(4 * scale)
        limit = picture.height if horizontal else picture.width
        if position in (0, limit):
            return position
        samples = [round(start + (end - start) * i / 12) for i in range(2, 11)]

        def edge(pos):
            total = 0
            for point in samples:
                before = original[point, pos - 2] if horizontal else original[pos - 2, point]
                after = original[point, pos + 1] if horizontal else original[pos + 1, point]
                total += sum(abs(a - b) for a, b in zip(before, after))
            return total, -abs(pos - position)

        return max(range(max(2, position - radius), min(limit - 2, position + radius) + 1),
                   key=edge, default=position)

    def closest(bounds):
        x, y, r, b = bounds
        return (boundary(x, y, b, horizontal=False), boundary(y, x, r, horizontal=True),
                boundary(r, y, b, horizontal=False), boundary(b, x, r, horizontal=True))

    coarse = nsmallest(6, windows())
    # App chrome can look closer at twelve sample points than the actual
    # garment. Also seed full-width photos from strong horizontal post edges;
    # the same strict interior pixel verification below still decides a match.
    edges = nlargest(18, ((sum(sum(abs(a - b) for a, b in zip(pixels[x, y - 1], pixels[x, y + 1]))
                              for x in range(8, width - 8, 8)), y) for y in range(1, height - 1)))
    edge_windows = []
    for _, edge in edges:
        for w in range(width, int(width * .84), -3):
            h = round(w / ratio)
            if not width * .18 <= h <= height * .90:
                continue
            left = (width - w) // 2
            for top in (edge, edge - h):
                if 0 <= top <= height - h:
                    edge_windows.append((score(left, top, w, h), left, top, w))
    coarse += nsmallest(6, edge_windows)
    coarse.sort()
    if not coarse or coarse[0][0] > len(points) * 3 * 24:
        return False
    for cost, x, y, w, h in nsmallest(12, set(refined(coarse))):
        if cost > len(points) * 3 * 18:
            break
        bounds = (round(x * scale), round(y * scale),
                  min(picture.width, round((x + w) * scale)), min(picture.height, round((y + h) * scale)))
        for box in (closest(bounds), bounds):
            left, top, right, bottom = box
            if right <= left or bottom <= top or abs((right - left) / (bottom - top) / ratio - 1) > .04:
                continue
            actual = picture.resize((SIDE, SIDE), Image.Resampling.LANCZOS, box=box).crop(interior)
            diff = ImageChops.difference(actual, expected)
            regional = diff.copy()
            # Instagram overlays its small 1/4 carousel badge in this corner.
            # Keep the full-image RMS cap and every other regional check.
            regional.paste((0, 0, 0), (regional.width - 10, 0, regional.width, 10))
            full_rms = max(ImageStat.Stat(diff).rms)
            tile_rms = sorted(
                max(ImageStat.Stat(regional.crop((a, b, min(a + TILE, diff.width), min(b + TILE, diff.height)))).rms)
                for b in range(0, diff.height, TILE) for a in range(0, diff.width, TILE)
            )
            strict_ok = full_rms <= 5.5 and tile_rms[-1] <= 11
            # Tolerate at most 2 occluded edge tiles (e.g. TikTok/FB/IG heart/share/caption overlay)
            # while requiring clean median and 14/16 tiles to match tightly.
            overlay_ok = (
                len(tile_rms) >= 9
                and full_rms <= 9.5
                and tile_rms[len(tile_rms) // 2] <= 6.5
                and tile_rms[-3] <= 11.0
            )
            if strict_ok or overlay_ok:
                return 'collage' if w <= width * .6 else 'single'
    return False


def match_inline_photo(image, references):
    """Return one product and any consistent color from store-local references."""
    if not isinstance(image, str) or not image.startswith('data:image/'):
        return None
    header, _, encoded = image.partition(',')
    if not header.endswith(';base64') or len(encoded) > 4 * ((MAX_BYTES + 2) // 3):
        return None
    try:
        picture = _picture(io.BytesIO(base64.b64decode(encoded, validate=True)))
    except (binascii.Error, OSError, ValueError, Image.DecompressionBombError):
        return None
    if not picture:
        return None

    trimmed_pic = image_match_cache.trim_letterbox(picture)
    aspect = trimmed_pic.width / trimmed_pic.height
    customer = aspect, trimmed_pic.resize((SIDE, SIDE), Image.Resampling.LANCZOS)
    cust_dhash = image_match_cache.compute_dhash(trimmed_pic)
    screen = (picture.resize((224, round(224 / (picture.width / picture.height))), Image.Resampling.LANCZOS)
              if .25 <= (picture.width / picture.height) <= .77 else None)
    matches = {}
    candidates = []
    for product_id, color, filename in references:
        try:
            path = Path(filename)
            stat = path.stat()
            if not 0 < stat.st_size <= MAX_BYTES:
                continue
            catalog = _catalog_thumbnail(path, stat.st_mtime_ns, stat.st_size)
        except (OSError, ValueError, Image.DecompressionBombError):
            continue
        if not catalog:
            continue
        candidates.append((product_id, color, catalog))
        if _same_photo(customer, catalog):
            matches.setdefault(product_id, set()).add(color)
            if len(matches) > 1:
                return None
    if not matches:
        for product_id, color, catalog in candidates:
            if _dhash_same_photo(customer, cust_dhash, catalog):
                matches.setdefault(product_id, set()).add(color)
                if len(matches) > 1:
                    return None
    if not matches and screen:
        assets = {}
        for pid, _, catalog in candidates:
            assets.setdefault((catalog[0], catalog[1].tobytes()), set()).add(pid)
        ambiguous_products = set().union(*(ids for ids in assets.values() if len(ids) > 1))
        for product_id, color, catalog in candidates:
            scene = _screenshot_match(picture, screen, catalog)
            if scene:
                # One tile identifies the model, not which tile the customer
                # means. Shared catalog photos make that collage ambiguous.
                if scene == 'collage' and product_id in ambiguous_products:
                    return None
                matches.setdefault(product_id, set()).add('' if scene == 'collage' else color)
                if len(matches) > 1:
                    return None
    if not matches:
        return None
    product_id, colors = next(iter(matches.items()))
    colors.discard('')
    return product_id, next(iter(colors)) if len(colors) == 1 else ''
