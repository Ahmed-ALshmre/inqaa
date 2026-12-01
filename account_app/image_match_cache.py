"""Persistent SQLite visual fingerprint cache (SHA-256 + perceptual dHash).

Eliminates redundant OpenRouter vision_match calls when multiple customers send
the same ad photo, product photo, or mobile screenshot (0 tokens, <5ms lookup).
Pure Pillow implementation with zero external ML dependencies.
"""
import base64
import binascii
from datetime import datetime, timezone
import hashlib
import io
import sqlite3

from PIL import Image, ImageChops, ImageOps

MAX_DHASH_DISTANCE = 5       # Strict Hamming threshold out of 64 bits
AMBIGUOUS_MARGIN = 7         # Refuse if a different product is also within 7 bits
MAX_CACHE_SCAN = 1500        # Cap per-store scan for <5ms latency


def init_db(db):
    db.execute("""
        CREATE TABLE IF NOT EXISTS verified_image_matches (
            store_id TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            dhash TEXT NOT NULL,
            product_id TEXT NOT NULL,
            observed_color TEXT NOT NULL DEFAULT '',
            source TEXT NOT NULL DEFAULT 'vision',
            hits INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            last_hit_at TEXT NOT NULL,
            PRIMARY KEY (store_id, sha256)
        )
    """)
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


def compute_dhash(picture):
    """Compute a 64-bit perceptual difference hash (16-char hex string)."""
    trimmed = trim_letterbox(picture)
    gray = trimmed.convert('L').resize((9, 8), Image.Resampling.LANCZOS)
    pixels = list(gray.getdata())
    bits = 0
    for row in range(8):
        offset = row * 9
        for col in range(8):
            bits = (bits << 1) | (1 if pixels[offset + col] > pixels[offset + col + 1] else 0)
    return f'{bits:016x}'


def hamming_distance(hex_a, hex_b):
    try:
        return (int(hex_a, 16) ^ int(hex_b, 16)).bit_count()
    except (TypeError, ValueError):
        return 64


def fingerprint(image_ref):
    """Return (sha256_hex, dhash_hex) for an inline data URL or raw image bytes."""
    raw = _decode_image_bytes(image_ref)
    if not raw:
        return None
    sha = hashlib.sha256(raw).hexdigest()
    try:
        with Image.open(io.BytesIO(raw)) as img:
            if getattr(img, 'is_animated', False) or img.width * img.height > 24_000_000:
                return None
            pic = ImageOps.exif_transpose(img).convert('RGB')
            dh = compute_dhash(pic)
    except Exception:
        return None
    return sha, dh


def lookup(db, store_id, image_ref, active_product_ids):
    """Zero-token local lookup by exact SHA-256 or strict perceptual dHash."""
    if db is None or not store_id or not active_product_ids:
        return None
    fp = fingerprint(image_ref)
    if not fp:
        return None
    sha, dh = fp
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
        else:
            candidates = db.execute(
                '''SELECT product_id, observed_color, dhash, sha256
                   FROM verified_image_matches WHERE store_id=?
                   ORDER BY hits DESC, last_hit_at DESC LIMIT ?''',
                (store_id, MAX_CACHE_SCAN),
            ).fetchall()
            best_dist = 64
            best_row = None
            near_products = set()
            for pid, color, cand_dh, cand_sha in candidates:
                pid_s = str(pid)
                if pid_s not in active:
                    continue
                dist = hamming_distance(dh, cand_dh)
                if dist <= AMBIGUOUS_MARGIN:
                    near_products.add(pid_s)
                if dist <= MAX_DHASH_DISTANCE and dist < best_dist:
                    best_dist = dist
                    best_row = (pid_s, str(color or ''), str(cand_sha))
            # Only trust perceptual match when no other active product is close
            if best_row and len(near_products) == 1:
                matched = best_row
                source = f'local_dhash_cache_d{best_dist}'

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
    """Persist a verified product image match so future identical/recompressed photos cost 0 tokens."""
    if db is None or not store_id or not product_id:
        return False
    fp = fingerprint(image_ref)
    if not fp:
        return False
    sha, dh = fp
    now = datetime.now(timezone.utc).isoformat()
    try:
        init_db(db)
        in_tx = getattr(db, 'in_transaction', False)
        db.execute(
            '''INSERT INTO verified_image_matches
               (store_id, sha256, dhash, product_id, observed_color, source, hits, created_at, last_hit_at)
               VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?)
               ON CONFLICT(store_id, sha256) DO UPDATE SET
                   dhash=excluded.dhash,
                   product_id=excluded.product_id,
                   observed_color=CASE WHEN excluded.observed_color<>'' THEN excluded.observed_color ELSE observed_color END,
                   source=excluded.source,
                   last_hit_at=excluded.last_hit_at''',
            (store_id, sha, dh, str(product_id), str(observed_color or ''), str(source or 'vision'), now, now),
        )
        if not in_tx:
            db.commit()
        return True
    except sqlite3.Error:
        return False
