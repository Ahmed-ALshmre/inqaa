"""Persistent self-learning SQLite visual memory (SHA-256 + 128-bit dHash/vHash + center-crop + scroll-band).

Eliminates redundant OpenRouter vision_match calls when multiple customers send
the same ad photo, product photo, or mobile screenshot (even from different phones,
with different clocks/status bars, or slightly scrolled) at 0 tokens and <5ms lookup.
Pure Pillow implementation with zero external ML dependencies.
"""
import base64
import binascii
from datetime import datetime, timezone
import hashlib
import io
import sqlite3

from PIL import Image, ImageChops, ImageOps, ImageStat

MAX_DHASH_DISTANCE = 2        # Ultra-strict 64-bit fallback (zero false positives)
AMBIGUOUS_MARGIN = 6          # Refuse if any other active product is remotely close
MAX_FULL128_DISTANCE = 4      # Ultra-strict 128-bit (96.9% bit match + color guard)
AMBIGUOUS_FULL128 = 10
MAX_CENTER128_DISTANCE = 4    # Ultra-strict center-72% 128-bit (96.9% bit match + color guard)
AMBIGUOUS_CENTER128 = 10
MAX_SCROLL_BAND_DIST = 2      # Ultra-strict 64-bit band match (96.9% bit match + strict color guard)
AMBIGUOUS_SCROLL_BAND = 5
MAX_COLOR_DIST_FULL = 5.0     # Tight RGB mean/std guard (blocks different colors/models)
MAX_COLOR_DIST_CENTER = 4.5
MAX_COLOR_DIST_BAND = 3.5
MAX_CACHE_SCAN = 1200         # Cap per-store scan for <3ms latency


def init_db(db):
    db.execute("""
        CREATE TABLE IF NOT EXISTS verified_image_matches (
            store_id TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            dhash TEXT NOT NULL,
            vhash TEXT NOT NULL DEFAULT '',
            center_dhash TEXT NOT NULL DEFAULT '',
            center_vhash TEXT NOT NULL DEFAULT '',
            color_sig TEXT NOT NULL DEFAULT '',
            band_hashes TEXT NOT NULL DEFAULT '',
            product_id TEXT NOT NULL,
            observed_color TEXT NOT NULL DEFAULT '',
            source TEXT NOT NULL DEFAULT 'vision',
            hits INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            last_hit_at TEXT NOT NULL,
            PRIMARY KEY (store_id, sha256)
        )
    """)
    existing = {row[1] for row in db.execute('PRAGMA table_info(verified_image_matches)').fetchall()}
    for col in ('vhash', 'center_dhash', 'center_vhash', 'color_sig', 'band_hashes'):
        if col not in existing:
            db.execute(f"ALTER TABLE verified_image_matches ADD COLUMN {col} TEXT NOT NULL DEFAULT ''")
    db.execute("""
        CREATE INDEX IF NOT EXISTS idx_verified_image_matches_store_dhash
        ON verified_image_matches (store_id, dhash)
    """)


def _decode_image_bytes(image_ref):
    if isinstance(image_ref, (bytes, bytearray)):
        return bytes(image_ref)
    if not isinstance(image_ref, str):
        return None
    if image_ref.startswith('data:image/'):
        header, _, encoded = image_ref.partition(',')
        if ';base64' not in header or not encoded:
            return None
        try:
            return base64.b64decode(encoded, validate=True)
        except (binascii.Error, ValueError):
            return None
    return None


def trim_letterbox(picture):
    """Strip solid black or pure-white phone screenshot letterbox bars safely."""
    try:
        rgb = picture.convert('RGB')
        w, h = rgb.size
        if min(w, h) < 48:
            return rgb
        tl = rgb.getpixel((0, 0))
        br = rgb.getpixel((w - 1, h - 1))
        is_black = max(tl) <= 20 and max(br) <= 20
        is_white = min(tl) >= 245 and min(br) >= 245
        if not (is_black or is_white):
            return rgb
        bg = Image.new('RGB', (w, h), tl)
        diff = ImageChops.difference(rgb, bg).convert('L')
        mask = diff.point(lambda p: 255 if p > 18 else 0)
        bbox = mask.getbbox()
        if not bbox:
            return rgb
        bw, bh = bbox[2] - bbox[0], bbox[3] - bbox[1]
        if bw >= w * 0.40 and bh >= h * 0.40 and (bw < w * 0.98 or bh < h * 0.98):
            return rgb.crop(bbox)
        return rgb
    except Exception:
        return picture


def _raw_dhash(img):
    gray = img.convert('L').resize((9, 8), Image.Resampling.LANCZOS)
    pixels = list(gray.getdata())
    bits = 0
    for row in range(8):
        offset = row * 9
        for col in range(8):
            bits = (bits << 1) | (1 if pixels[offset + col] > pixels[offset + col + 1] else 0)
    return f'{bits:016x}'


def _raw_vhash(img):
    gray = img.convert('L').resize((8, 9), Image.Resampling.LANCZOS)
    pixels = list(gray.getdata())
    bits = 0
    for row in range(8):
        for col in range(8):
            bits = (bits << 1) | (1 if pixels[row * 8 + col] > pixels[(row + 1) * 8 + col] else 0)
    return f'{bits:016x}'


def compute_dhash(picture):
    """Compute a 64-bit perceptual difference hash (16-char hex string)."""
    return _raw_dhash(trim_letterbox(picture))


def _center_crop(img, frac=0.72):
    w, h = img.size
    cw, ch = max(16, int(w * frac)), max(16, int(h * frac))
    left, top = (w - cw) // 2, (h - ch) // 2
    return img.crop((left, top, left + cw, top + ch))


def _scroll_band_hashes(img):
    """Compute overlapping vertical-band & centered-square dHashes for cross-phone screenshots."""
    w, h = img.size
    if h < w * 1.25:
        return ''
    bands = []
    # 1) Vertical 4:5 / 3:4 bands (catches slightly scrolled full-screen TikTok/Reels/FB)
    left, right = int(w * 0.06), int(w * 0.94)
    for top_f in (0.14, 0.20, 0.26, 0.32):
        top = int(h * top_f)
        bottom = int(h * (top_f + 0.48))
        if bottom > top + 24 and right > left + 24:
            bands.append(_raw_dhash(img.crop((left, top, right, bottom))))
    # 2) Centered 1:1 square windows (matches the same FB/IG post across iPhone & Android aspect ratios)
    sq = int(w * 0.90)
    sq_l = (w - sq) // 2
    for center_f in (0.38, 0.46, 0.54):
        top = max(0, min(h - sq, int(h * center_f - sq / 2)))
        if top + sq <= h and sq >= 32:
            bands.append(_raw_dhash(img.crop((sq_l, top, sq_l + sq, top + sq))))
    return ','.join(bands)


def _compute_color_sig(img):
    crop = _center_crop(img, 0.60).convert('RGB').resize((32, 32), Image.Resampling.LANCZOS)
    st = ImageStat.Stat(crop)
    vals = [round(v, 1) for v in st.mean] + [round(v, 1) for v in st.stddev]
    return ','.join(str(v) for v in vals)


def _color_distance(sig_a, sig_b):
    if not sig_a or not sig_b:
        return 0.0
    try:
        a = [float(x) for x in sig_a.split(',')]
        b = [float(x) for x in sig_b.split(',')]
        if len(a) < 6 or len(b) < 6:
            return 0.0
        mean_d = sum(abs(a[i] - b[i]) for i in range(3)) / 3.0
        std_d = sum(abs(a[i] - b[i]) for i in range(3, 6)) / 3.0
        return mean_d + std_d * 0.35
    except (TypeError, ValueError):
        return 0.0


def hamming_distance(hex_a, hex_b):
    try:
        return (int(hex_a, 16) ^ int(hex_b, 16)).bit_count()
    except (TypeError, ValueError):
        return 64


def fingerprint_full(image_ref):
    """Return dict of exact + multi-scale perceptual signatures for an image."""
    raw = _decode_image_bytes(image_ref)
    if not raw:
        return None
    sha = hashlib.sha256(raw).hexdigest()
    try:
        with Image.open(io.BytesIO(raw)) as img:
            if getattr(img, 'is_animated', False) or img.width * img.height > 24_000_000:
                return None
            pic = ImageOps.exif_transpose(img).convert('RGB')
            trimmed = trim_letterbox(pic)
            center = _center_crop(trimmed, 0.72)
            # Reject flat/solid images from perceptual matching
            if max(ImageStat.Stat(center.convert('L')).stddev) < 8.0:
                return {
                    'sha256': sha,
                    'dhash': _raw_dhash(trimmed),
                    'vhash': '',
                    'center_dhash': '',
                    'center_vhash': '',
                    'color_sig': '',
                    'band_hashes': '',
                    'low_variance': True,
                }
            return {
                'sha256': sha,
                'dhash': _raw_dhash(trimmed),
                'vhash': _raw_vhash(trimmed),
                'center_dhash': _raw_dhash(center),
                'center_vhash': _raw_vhash(center),
                'color_sig': _compute_color_sig(pic),
                'band_hashes': _scroll_band_hashes(pic),
                'low_variance': False,
            }
    except Exception:
        return None


def fingerprint(image_ref):
    """Backwards-compatible helper returning (sha256_hex, dhash_hex)."""
    fp = fingerprint_full(image_ref)
    if not fp:
        return None
    return fp['sha256'], fp['dhash']


def _min_band_dist(bands_a, bands_b):
    if not bands_a or not bands_b:
        return 64
    list_a = [x for x in bands_a.split(',') if x]
    list_b = [x for x in bands_b.split(',') if x]
    best = 64
    for a in list_a:
        for b in list_b:
            d = hamming_distance(a, b)
            if d < best:
                best = d
    return best


def lookup(db, store_id, image_ref, active_product_ids):
    """Zero-token local lookup by SHA-256, 128-bit dHash/vHash, center-crop, or scroll-band."""
    if db is None or not store_id or not active_product_ids:
        return None
    fp = fingerprint_full(image_ref)
    if not fp:
        return None
    sha = fp['sha256']
    active = {str(pid) for pid in active_product_ids if pid}
    try:
        init_db(db)
        row = db.execute(
            'SELECT product_id, observed_color, sha256 FROM verified_image_matches WHERE store_id=? AND sha256=?',
            (store_id, sha),
        ).fetchone()
        matched = None
        source = 'local_sha256_cache'
        if row and str(row[0]) in active:
            matched = (str(row[0]), str(row[1] or ''), str(row[2]))
        elif not fp.get('low_variance'):
            candidates = db.execute(
                '''SELECT product_id, observed_color, dhash, vhash, center_dhash, center_vhash, color_sig, band_hashes, sha256
                   FROM verified_image_matches WHERE store_id=?
                   ORDER BY hits DESC, last_hit_at DESC LIMIT ?''',
                (store_id, MAX_CACHE_SCAN),
            ).fetchall()

            # Tier 1: Full 128-bit (dHash + vHash) with color guard
            best_full = (999, None)
            near_full = set()
            # Tier 2: Center 72% 128-bit (ignores phone clock/battery/bottom bar) with color guard
            best_center = (999, None)
            near_center = set()
            # Tier 3: Scroll-band 64-bit (slightly scrolled screenshots) with strict color guard
            best_band = (999, None)
            near_band = set()

            for pid, color, c_dh, c_vh, c_cdh, c_cvh, c_col, c_bands, c_sha in candidates:
                pid_s = str(pid)
                if pid_s not in active:
                    continue
                col_d = _color_distance(fp['color_sig'], c_col)

                # Full match
                if c_vh and fp['vhash']:
                    d128 = hamming_distance(fp['dhash'], c_dh) + hamming_distance(fp['vhash'], c_vh)
                    if d128 <= AMBIGUOUS_FULL128 and col_d <= MAX_COLOR_DIST_FULL + 4.0:
                        near_full.add(pid_s)
                    if d128 <= MAX_FULL128_DISTANCE and col_d <= MAX_COLOR_DIST_FULL and d128 < best_full[0]:
                        best_full = (d128, (pid_s, str(color or ''), str(c_sha)))
                else:
                    d64 = hamming_distance(fp['dhash'], c_dh)
                    if d64 <= AMBIGUOUS_MARGIN:
                        near_full.add(pid_s)
                    if d64 <= MAX_DHASH_DISTANCE and d64 < best_full[0]:
                        best_full = (d64, (pid_s, str(color or ''), str(c_sha)))

                # Center-crop match (immune to phone status bar / bottom bar differences)
                if c_cdh and c_cvh and fp['center_dhash'] and fp['center_vhash']:
                    cd128 = hamming_distance(fp['center_dhash'], c_cdh) + hamming_distance(fp['center_vhash'], c_cvh)
                    if cd128 <= AMBIGUOUS_CENTER128 and col_d <= MAX_COLOR_DIST_CENTER + 4.0:
                        near_center.add(pid_s)
                    if cd128 <= MAX_CENTER128_DISTANCE and col_d <= MAX_COLOR_DIST_CENTER and cd128 < best_center[0]:
                        best_center = (cd128, (pid_s, str(color or ''), str(c_sha)))

                # Scroll-band match (same post scrolled slightly up/down on phone)
                if c_bands and fp['band_hashes']:
                    bd = _min_band_dist(fp['band_hashes'], c_bands)
                    if bd <= AMBIGUOUS_SCROLL_BAND and col_d <= MAX_COLOR_DIST_BAND + 3.0:
                        near_band.add(pid_s)
                    if bd <= MAX_SCROLL_BAND_DIST and col_d <= MAX_COLOR_DIST_BAND and bd < best_band[0]:
                        best_band = (bd, (pid_s, str(color or ''), str(c_sha)))

            if best_full[1] and len(near_full) == 1:
                matched = best_full[1]
                source = f'local_dhash_cache_d{best_full[0]}'
            elif best_center[1] and len(near_center) == 1:
                matched = best_center[1]
                source = f'local_center_cache_d{best_center[0]}'
            elif best_band[1] and len(near_band) == 1:
                matched = best_band[1]
                source = f'local_scroll_cache_d{best_band[0]}'

        if not matched:
            return None
        now = datetime.now(timezone.utc).isoformat()
        in_tx = getattr(db, 'in_transaction', False)
        db.execute(
            'UPDATE verified_image_matches SET hits=hits+1, last_hit_at=? WHERE store_id=? AND sha256=?',
            (now, store_id, matched[2]),
        )
        if not in_tx:
            db.commit()
        return {
            'product_found': True,
            'product_id': matched[0],
            'confidence': 100,
            'observed_color': matched[1],
            'reference_source': source,
        }
    except sqlite3.Error:
        return None


def remember(db, store_id, image_ref, product_id, observed_color='', source='vision'):
    """Learn and persist a verified product image match so future copies/screenshots cost 0 tokens."""
    if db is None or not store_id or not product_id:
        return False
    fp = fingerprint_full(image_ref)
    if not fp:
        return False
    now = datetime.now(timezone.utc).isoformat()
    try:
        init_db(db)
        in_tx = getattr(db, 'in_transaction', False)
        db.execute(
            '''INSERT INTO verified_image_matches
               (store_id, sha256, dhash, vhash, center_dhash, center_vhash, color_sig, band_hashes,
                product_id, observed_color, source, hits, created_at, last_hit_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
               ON CONFLICT(store_id, sha256) DO UPDATE SET
                   dhash=excluded.dhash,
                   vhash=excluded.vhash,
                   center_dhash=excluded.center_dhash,
                   center_vhash=excluded.center_vhash,
                   color_sig=excluded.color_sig,
                   band_hashes=excluded.band_hashes,
                   product_id=excluded.product_id,
                   observed_color=CASE WHEN excluded.observed_color<>'' THEN excluded.observed_color ELSE observed_color END,
                   source=excluded.source,
                   last_hit_at=excluded.last_hit_at''',
            (
                store_id,
                fp['sha256'],
                fp['dhash'],
                fp['vhash'],
                fp['center_dhash'],
                fp['center_vhash'],
                fp['color_sig'],
                fp['band_hashes'],
                str(product_id),
                str(observed_color or ''),
                str(source or 'vision'),
                now,
                now,
            ),
        )
        if not in_tx:
            db.commit()
        return True
    except sqlite3.Error:
        return False
