"""Video ads, reels and links are recognized from their own screenshots. No network."""
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

from account_app import ad_attribution, app as m, video_frames
from account_app.sales_runtime.live import open_pasted_link
from account_app.sales_runtime.preview import ImageObserver, media_input
from account_app.sales_runtime.store import Scope
from account_app.tests import test_dec22_live_conversations as chats

REEL = 'https://www.facebook.com/reel/1234567890?fs=e'
AD = 'https://www.facebook.com/ads/image/?d=synthetic'
VIDEO = 'https://video.xx.fbcdn.net/v/clip.mp4?oh=1&oe=2'
COVER = 'https://scontent.xx.fbcdn.net/v/cover.jpg?oh=1&oe=2'
JPEG = b'\xff\xd8\xff' + b'0' * 64


def clip(*colors, seconds=2):
    """A real MP4 whose picture changes colour every `seconds`."""
    with tempfile.TemporaryDirectory() as folder:
        path = os.path.join(folder, 'clip.mp4')
        inputs = [arg for c in colors for arg in ('-f', 'lavfi', '-i', f'color=c={c}:s=320x240:d={seconds}:r=10')]
        subprocess.run(['ffmpeg', '-v', 'error', *inputs, '-filter_complex', f'concat=n={len(colors)}:v=1',
                        '-pix_fmt', 'yuv420p', path], check=True, timeout=30)
        with open(path, 'rb') as handle:
            return handle.read()


class Reply:
    def __init__(self, body=b'', mime='', status=200, location=None):
        self.body, self.status_code = body, status
        self.headers = {'Content-Type': mime, **({'Location': location} if location else {})}

    def __enter__(self): return self
    def __exit__(self, *_): return False
    def iter_content(self, _): yield self.body


def site(pages):
    asked = []
    def get(url, **_):
        asked.append(url)
        return pages.get(url) or Reply(status=404)
    get.asked = asked
    return get


def color_match(names):
    """Stands in for Vision: reads the real pixels of a screenshot."""
    import base64, io
    from PIL import Image
    def match(shot, products):
        r, g, b = Image.open(io.BytesIO(base64.b64decode(shot.split(',', 1)[1]))).convert('RGB').getpixel((50, 50))
        color = 'red' if r > 150 and g < 90 else 'blue' if b > 150 and r < 90 else 'other'
        pid = names.get(color)
        return dict(product_found=bool(pid), product_id=pid or '', confidence=95 if pid else 0)
    return match


@unittest.skipUnless(shutil.which('ffmpeg') and shutil.which('ffprobe'), 'ffmpeg is installed by the Dockerfile')
class VideoFrameTests(unittest.TestCase):
    def setUp(self):
        video_frames._CACHE.clear()
        m._AD_IMAGE_MISS_CACHE.clear()

    def open(self, pages):
        return patch.object(video_frames.requests, 'get', side_effect=site(pages))

    def reel_pages(self, video):
        page = (f'<html><meta property="og:image" content="{COVER.replace("&", "&amp;")}">'
                f'<meta property="og:video" content="{VIDEO.replace("&", "&amp;")}"></html>')
        return {REEL: Reply(page.encode(), 'text/html; charset=utf-8'), VIDEO: Reply(video, 'video/mp4'),
                COVER: Reply(JPEG, 'image/jpeg')}

    def test_screenshots_cover_the_whole_video(self):
        shots = video_frames.frames(clip('red', 'blue'))
        self.assertGreaterEqual(len(shots), 2)
        seen = video_frames.identify([video_frames._as_url(s) for s in shots], color_match(dict(red='P1', blue='P2')), [])
        self.assertEqual({'P1', 'P2'}, set(seen['product_ids']))
        self.assertEqual([], video_frames.frames(b'not a video'))

    def test_reel_page_opens_its_video_then_its_cover(self):
        with self.open(self.reel_pages(clip('red'))):
            self.assertTrue(video_frames.pictures(REEL)[0].startswith('data:image/jpeg'))
        video_frames._CACHE.clear()
        pages = self.reel_pages(b'')
        pages[VIDEO] = Reply(status=403)
        with self.open(pages):
            self.assertEqual(1, len(video_frames.pictures(REEL)))

    def test_ad_preview_redirect_and_direct_picture(self):
        with self.open({AD: Reply(status=302, location=COVER), COVER: Reply(JPEG, 'image/jpeg')}):
            self.assertEqual(1, len(video_frames.pictures(AD)))

    def test_unknown_or_internal_addresses_are_never_requested(self):
        get = site({REEL: Reply(status=302, location='https://169.254.169.254/latest')})
        with patch.object(video_frames.requests, 'get', side_effect=get):
            for url in ('http://localhost/', 'https://127.0.0.1/a.mp4', 'https://facebook.com.evil.test/reel/1',
                        'https://evil.test/a.mp4', 'file:///etc/passwd'):
                self.assertEqual([], video_frames.pictures(url), url)
            self.assertEqual([], get.asked)
            self.assertEqual([], video_frames.pictures(REEL))
            page = '<meta property="og:image" content="https://10.0.0.1/x.jpg">'
            self.assertEqual(['https://10.0.0.1/x.jpg'], video_frames.page_media(page, REEL))
            self.assertEqual([REEL], get.asked)

    def link(self, ad, pages, match):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'products.json')
            with open(path, 'w', encoding='utf-8') as handle:
                json.dump([dict(store_id='baraah-kids', product_id=pid, product_name=pid, price='1000', status='active',
                                ad_id='', ad_ids=[]) for pid in ('P1', 'P2')], handle)
            with patch.object(m, 'PRODUCTS_FILE', path), patch.object(m, 'DB_PATH', os.path.join(folder, 'db')), \
                    patch.object(m, 'match_customer_image_with_catalog', side_effect=match), self.open(pages):
                result = m.auto_link_ad_from_image('baraah-kids', ad)
            with open(path, encoding='utf-8') as handle:
                return result, {p['product_id']: ad_attribution.product_ids(p) for p in json.load(handle)}

    def test_video_ad_updates_the_product_card(self):
        result, cards = self.link(dict(ad_id='990000000000000001', video_url=REEL),
                                  self.reel_pages(clip('red', 'red')), color_match(dict(red='P1')))
        self.assertTrue(result['linked'], result)
        self.assertEqual({'P1': ['990000000000000001'], 'P2': []}, cards)

    def test_ad_preview_picture_updates_the_product_card(self):
        result, cards = self.link(dict(ad_id='990000000000000002', video_url=AD),
                                  {AD: Reply(status=302, location=COVER), COVER: Reply(JPEG, 'image/jpeg')},
                                  lambda *_: dict(product_found=True, product_id='P2', confidence=93))
        self.assertTrue(result['linked'], result)
        self.assertEqual(['990000000000000002'], cards['P2'])

    def test_ad_with_two_products_low_confidence_or_closed_link_is_not_saved(self):
        two = self.link(dict(ad_id='990000000000000003', video_url=REEL), self.reel_pages(clip('red', 'blue')),
                        color_match(dict(red='P1', blue='P2')))
        self.assertEqual('ad_shows_several_products', two[0]['reason'])
        video_frames._CACHE.clear()
        low = self.link(dict(ad_id='990000000000000004', video_url=AD),
                        {AD: Reply(JPEG, 'image/jpeg')}, lambda *_: dict(product_found=True, product_id='P1', confidence=60))
        self.assertEqual('low_confidence', low[0]['reason'])
        closed = self.link(dict(ad_id='990000000000000005', video_url=REEL), {}, color_match({}))
        self.assertEqual('ad_media_unopened', closed[0]['reason'])
        for _, cards in (two, low, closed):
            self.assertEqual({'P1': [], 'P2': []}, cards)

    def test_customer_video_is_matched(self):
        self.assertEqual(('video', [REEL]), media_input([dict(type='video', payload={'url': REEL})]))
        self.assertEqual(('file', None), media_input([dict(type='file', payload={'url': 'https://evil.test/a.pdf'})]))
        self.assertEqual([REEL], video_frames.links(f'شكد سعر هذا {REEL}، و https://evil.test/x'))
        scope = Scope('baraah-kids', 'zernio', 'a', 'b')
        with self.open(self.reel_pages(clip('red', 'red'))):
            seen = ImageObserver(None, color_match(dict(red='P1')))(scope, 'video', [REEL], [])
        self.assertEqual(('matched', ['P1']), (seen['status'], seen['product_ids']))
        self.assertEqual('unsupported', ImageObserver(None, color_match({}))(scope, 'video', ['https://evil.test/a'], [])['status'])


class VideoConversationTests(unittest.TestCase):
    setUp = chats.ConversationTests.setUp
    tearDown = chats.ConversationTests.tearDown
    replay = chats.ConversationTests.replay
    send = chats.ConversationTests.send
    text = chats.ConversationTests.text
    start = chats.ConversationTests.start

    def watch(self, observation, text=''):
        self.start()
        self.entry.media = lambda *_: observation
        result, parts = self.send(text, kind='video', refs=[REEL], ad=False)
        return result, parts, self.entry.store.snapshot(self.scope)['data'].get('focus_product_id')

    def test_recognized_video_selects_the_product_like_a_photo(self):
        for text in ('', 'شكد السعر'):
            with self.subTest(text):
                self.tearDown()
                self.setUp()
                self.start()
                result, parts, focus = self.watch(dict(status='matched', product_ids=['J1']), text)
                self.assertEqual('J1', focus, result)
                self.assertNotIn('الملف ما فتح', self.text(parts))

    def test_video_with_two_products_or_unopened_still_asks(self):
        for seen in (dict(status='ambiguous', product_ids=['J1', 'J2']), dict(status='unsupported')):
            with self.subTest(seen['status']):
                self.tearDown()
                self.setUp()
                result, parts, focus = self.watch(seen)
                self.assertIsNone(focus)
                self.assertTrue(self.text(parts), result)

    def pasted(self, text, seen):
        self.start()
        self.entry.media = Mock(return_value=seen)
        event = dict(text=text, media_kind='text', media_ref=None, ad=None)
        open_pasted_link(self.entry, self.scope, event)
        return event['media_kind'], event['media_ref']

    def test_pasted_link_becomes_a_video_only_when_it_is_readable(self):
        question, opened = f'شكد التوصيل {REEL}', dict(status='matched', product_ids=['J1'])
        self.assertEqual(('video', [REEL]), self.pasted(question, opened))
        for closed in ('unsupported', 'unavailable'):
            self.assertEqual(('text', None), self.pasted(question, dict(status=closed)))
            self.assertEqual(('video', [REEL]), self.pasted(REEL, dict(status=closed)))
        self.pasted('شكد التوصيل https://evil.test/a', opened)
        self.entry.media.assert_not_called()

    def test_saved_product_link_is_not_guessed_from_its_picture(self):
        self.start()
        self.products[0]['product_url'] = REEL
        self.entry.media = Mock()
        event = dict(text=f'شكد السعر {REEL}', media_kind='text', media_ref=None)
        open_pasted_link(self.entry, self.scope, event)
        self.entry.media.assert_not_called()
        self.assertEqual('text', event['media_kind'])


if __name__ == '__main__':
    unittest.main()
