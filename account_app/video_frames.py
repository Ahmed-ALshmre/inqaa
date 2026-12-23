"""Pictures of the product inside a video, reel, post link or video ad.

Only social pages and their own media hosts are opened: an address typed by a
customer must never let the server read anything else.
"""
import base64
import html
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
from hashlib import sha256
from urllib.parse import parse_qs, urljoin, urlparse

import requests

try:
    from . import inbound_media
except ImportError:  # Production starts app.py as a top-level module.
    import inbound_media

PAGE_HOSTS = ('facebook.com', 'fb.watch', 'instagram.com', 'tiktok.com')
LINK = re.compile(r'https?://[^\s<>"\]\)]+', re.I)
MAX_PAGE_BYTES = 3 * 1024 * 1024
MAX_FRAMES = 4
_POSITIONS = (.1, .35, .6, .85)
_TOOL_SECONDS = 15
_CACHE = {}
_CACHE_SECONDS = 1800
_CACHE_ITEMS = 24
_LOCK = threading.Lock()
# One decode at a time: the web process shares its CPU with the replies.
_DECODE = threading.Semaphore(1)


def _unwrapped(url):
    """The address inside a Facebook or Instagram «leaving» link, which itself shows no picture."""
    for _ in range(2):
        parts = urlparse(str(url or ''))
        if (parts.hostname or '').lower() not in {'l.facebook.com', 'lm.facebook.com', 'l.instagram.com'}:
            break
        target = (parse_qs(parts.query).get('u') or [''])[0]
        if not target.lower().startswith(('http://', 'https://')):
            break
        url = target
    return url


def is_page(url):
    host = inbound_media._host(url)
    return bool(host and any(inbound_media._suffix(host, domain) for domain in PAGE_HOSTS))


def openable(url, base=''):
    url = _unwrapped(url)
    return is_page(url) or inbound_media.trusted_source(url, base)


def links(text):
    """Social links written inside a message, in order."""
    found = [_unwrapped(hit.group(0).rstrip('.,،؛!?؟')) for hit in LINK.finditer(str(text or ''))]
    return [url for url in dict.fromkeys(found) if is_page(url)]


def _tiktok_page(url):
    """A shared TikTok arrives as its player address, which shows nothing without a browser; the post page does."""
    if not inbound_media._suffix(inbound_media._host(url), 'tiktok.com'):
        return url
    post = re.match(r'/(?:player/v1|embed(?:/v\d)?|v|video|(?:share|@[^/]*)/(?:video|photo))/(\d{6,24})(?:[./]|$)',
                    urlparse(url).path)
    return f'https://www.tiktok.com/@_/video/{post[1]}' if post else url


def tiktok_media(text):
    """Every picture of a TikTok photo post, or the covers of a TikTok video."""
    data = re.search(r'<script[^>]*id="__UNIVERSAL_DATA_FOR_REHYDRATION__"[^>]*>(.*?)</script>', text, re.S)
    try:
        post = json.loads(data[1])['__DEFAULT_SCOPE__']['webapp.video-detail']['itemInfo']['itemStruct']
        photos = [photo['imageURL']['urlList'][0] for photo in (post.get('imagePost') or {}).get('images') or []]
        video = post.get('video') or {}
        found = photos or [video.get('originCover'), video.get('cover')]
    except (KeyError, IndexError, TypeError, ValueError, AttributeError):
        return []
    return list(dict.fromkeys(url for url in found if isinstance(url, str) and url))[:MAX_FRAMES]


def _download(url, base=''):
    """Follow allowed redirects only. Returns ('image'|'video', bytes, mime), ('page', text, url) or None."""
    current = _tiktok_page(_unwrapped(url))
    for _ in range(inbound_media.MAX_REDIRECTS + 1):
        if not (is_page(current) or inbound_media.trusted_redirect(current, base)):
            return None
        with requests.get(current, stream=True, allow_redirects=False, timeout=(3, 12),
                          headers={'Accept': 'text/html, image/*, video/*'}) as response:
            if response.status_code in (301, 302, 303, 307, 308):
                location = response.headers.get('Location')
                if not location:
                    return None
                current = _tiktok_page(_unwrapped(urljoin(current, location)))
                continue
            if response.status_code != 200:
                return None
            page = 'html' in response.headers.get('Content-Type', '').lower()
            limit = MAX_PAGE_BYTES if page else inbound_media.MAX_BYTES
            chunks, total = [], 0
            for chunk in response.iter_content(inbound_media.CHUNK_SIZE):
                total += len(chunk)
                if total > limit:
                    if page:
                        break  # The preview tags are at the top of the page.
                    return None
                chunks.append(chunk)
            data = b''.join(chunks)
            if page:
                return ('page', data.decode('utf-8', 'replace'), current) if is_page(current) else None
            sniffed = inbound_media._sniff(data, '')
            return (sniffed[0], data, sniffed[2]) if sniffed and sniffed[0] in {'image', 'video'} else None
    return None


def page_media(text, page_url):
    """The page's own preview addresses: its video first, then its cover picture."""
    found = {'video': [], 'image': []}
    for tag in re.findall(r'<meta\b[^>]*>', text, re.I):
        name = re.search(r'(?:property|name)\s*=\s*["\']([^"\']+)', tag, re.I)
        value = re.search(r'content\s*=\s*"([^"]*)"|content\s*=\s*\'([^\']*)\'', tag, re.I)
        if not name or not value:
            continue
        key = name[1].lower()
        kind = ('video' if key in {'og:video', 'og:video:url', 'og:video:secure_url'} else
                'image' if key in {'og:image', 'og:image:url', 'og:image:secure_url', 'twitter:image'} else '')
        if kind:
            target = urljoin(page_url, html.unescape(value[1] or value[2] or ''))
            if target not in found[kind]:
                found[kind].append(target)
    return found['video'][:2] + found['image'][:2]


def _tool(*command):
    return subprocess.run(command, stdin=subprocess.DEVNULL, capture_output=True, timeout=_TOOL_SECONDS, check=True).stdout


def frames(data):
    """JPEG screenshots spread over the video; identical ones are kept once."""
    if not (shutil.which('ffmpeg') and shutil.which('ffprobe')):
        print('[VideoFrames] ffmpeg is not installed', flush=True)
        return []
    result = []
    with _DECODE, tempfile.TemporaryDirectory() as folder:
        source = os.path.join(folder, 'source')
        with open(source, 'wb') as handle:
            handle.write(data)
        try:
            probe = json.loads(_tool('ffprobe', '-v', 'error', '-protocol_whitelist', 'file', '-show_entries',
                                     'format=duration', '-of', 'json', source))
            duration = float((probe.get('format') or {}).get('duration') or 0)
        except (subprocess.SubprocessError, OSError, ValueError):
            duration = 0
        for index, position in enumerate(_POSITIONS if duration > 1 else (0,)):
            target = os.path.join(folder, f'{index}.jpg')
            try:
                _tool('ffmpeg', '-v', 'error', '-nostdin', '-threads', '1', '-protocol_whitelist', 'file',
                      '-ss', f'{duration * position:.2f}', '-i', source, '-frames:v', '1',
                      '-vf', "scale='min(1024,iw)':-2", '-q:v', '3', target)
                with open(target, 'rb') as handle:
                    result.append(handle.read())
            except (subprocess.SubprocessError, OSError):
                continue
    return list(dict.fromkeys(item for item in result if item))[:MAX_FRAMES]


def _as_url(data, mime='image/jpeg'):
    return f'data:{mime};base64,{base64.b64encode(data).decode("ascii")}'


def pictures(url, base=''):
    """Data-URL screenshots for a video, picture, reel or post address; [] when it cannot be opened."""
    key = sha256(str(url).encode()).hexdigest()
    with _LOCK:
        saved = _CACHE.get(key)
        if saved and time.monotonic() - saved[0] < _CACHE_SECONDS:
            return list(saved[1])
    result = []
    try:
        opened = _download(url, base)
        if opened and opened[0] == 'page':
            album = tiktok_media(opened[1]) if inbound_media._suffix(inbound_media._host(opened[2]), 'tiktok.com') else []
            targets = album or page_media(opened[1], opened[2])
            opened = None
            for target in targets:
                candidate = _download(target, base) if inbound_media.trusted_redirect(target, base) or is_page(target) else None
                if not candidate or candidate[0] == 'page':
                    continue
                shots = frames(candidate[1]) if candidate[0] == 'video' else [candidate[1]]
                result += [_as_url(shot, 'image/jpeg' if candidate[0] == 'video' else candidate[2]) for shot in shots]
                if shots and not album:
                    break
        if opened:
            result = ([_as_url(shot) for shot in frames(opened[1])] if opened[0] == 'video'
                      else [_as_url(opened[1], opened[2])])
    except (requests.RequestException, OSError, ValueError) as exc:
        print(f'[VideoFrames] could not open media: {type(exc).__name__}', flush=True)
    if result:
        with _LOCK:
            while len(_CACHE) >= _CACHE_ITEMS:
                _CACHE.pop(next(iter(_CACHE)))
            _CACHE[key] = (time.monotonic(), tuple(result))
    return result


def identify(shots, match, products, *, quick=False):
    """Match every screenshot. A product counts when it is the only one the video shows.

    quick: a customer is waiting, so the first and last pictures are enough when they agree.

    Returns dict(product_ids, confidence, color, unavailable, votes).
    """
    votes, confidence, colors, unavailable, source = {}, {}, set(), False, None
    if quick and len(shots) > 2:
        shots = [shots[0], shots[-1], *shots[1:-1]]
    for position, shot in enumerate(shots):
        if quick and position == 2 and len(votes) == 1 and sum(votes.values()) == 2:
            break
        seen = match(shot, products)
        if not isinstance(seen, dict) or seen.get('service_error') or seen.get('pending'):
            unavailable = True
            continue
        product_id = str(seen.get('product_id') or '').strip()
        if not seen.get('product_found') or not product_id:
            continue
        votes[product_id] = votes.get(product_id, 0) + 1
        confidence[product_id] = max(confidence.get(product_id, 0), int(seen.get('confidence') or 0))
        colors.add(str(seen.get('observed_color') or ''))
        source = seen.get('reference_source') or source
    ordered = sorted(votes, key=votes.get, reverse=True)
    return dict(product_ids=ordered, votes=votes, unavailable=unavailable, source=source,
                confidence=confidence.get(ordered[0], 0) if ordered else 0,
                color=next(iter(colors)) if len(colors) == 1 else '')
