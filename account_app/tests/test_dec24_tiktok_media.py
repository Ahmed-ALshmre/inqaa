"""A TikTok shared in a direct message is read from its own post pictures. No network."""
import base64
import json
import threading
import time
import unittest
from unittest.mock import Mock, patch
from urllib.parse import quote

from account_app import app as m, video_frames
from account_app.sales_runtime.preview import ImageObserver, media_input
from account_app.sales_runtime.store import Scope
from account_app.tests.test_video_frames import JPEG, Reply, site

ID = '7000000000000000001'
PLAYER = f'https://www.tiktok.com/player/v1/{ID}?music_info=1&utm_source=dm'
POST = f'https://www.tiktok.com/@_/video/{ID}'
PHOTOS = [f'https://p16-common-sign.tiktokcdn-us.com/tos/{n}~image.jpeg?x-signature=a%3D' for n in (1, 2)]


def post_page(**item):
    data = {'__DEFAULT_SCOPE__': {'webapp.video-detail': {'itemInfo': {'itemStruct': item}}}}
    return Reply(('<html><script id="__UNIVERSAL_DATA_FOR_REHYDRATION__" type="application/json">'
                  + json.dumps(data).replace('/', '\\u002F') + '</script></html>').encode(), 'text/html')


def album(urls):
    return dict(imagePost=dict(images=[dict(imageURL=dict(urlList=[url])) for url in urls]), video=dict(cover=urls[0]))


class TikTokMediaTests(unittest.TestCase):
    def setUp(self):
        video_frames._CACHE.clear()

    def pictures(self, url, pages):
        get = site(pages)
        with patch.object(video_frames.requests, 'get', side_effect=get):
            return video_frames.pictures(url), get.asked

    def test_photo_post_gives_every_picture(self):
        shots, asked = self.pictures(PLAYER, {
            POST: post_page(**album(PHOTOS)), PHOTOS[0]: Reply(JPEG + b'1', 'image/jpeg'), PHOTOS[1]: Reply(JPEG + b'2', 'image/jpeg')})
        self.assertEqual([JPEG + b'1', JPEG + b'2'], [base64.b64decode(shot.split(',')[1]) for shot in shots])
        self.assertEqual([POST, *PHOTOS], asked)

    def test_one_picture_failing_keeps_the_other(self):
        shots, _ = self.pictures(PLAYER, {POST: post_page(**album(PHOTOS)), PHOTOS[1]: Reply(JPEG, 'image/jpeg')})
        self.assertEqual(1, len(shots))

    def test_video_post_gives_its_cover_and_short_links_are_followed(self):
        page = post_page(video=dict(originCover=PHOTOS[0], cover=PHOTOS[0], playAddr='https://v16.example/clip'))
        short = 'https://vt.tiktok.com/ZSabc/'
        shots, asked = self.pictures(short, {
            short: Reply(status=301, location=f'https://www.tiktok.com/@shop/video/{ID}?_r=1'),
            POST: page, PHOTOS[0]: Reply(JPEG, 'image/jpeg')})
        self.assertEqual(1, len(shots))
        self.assertEqual([short, POST, PHOTOS[0]], asked)

    def test_foreign_picture_addresses_and_broken_pages_are_refused(self):
        inside = 'https://internal.example/secret.jpg'
        shots, asked = self.pictures(PLAYER, {POST: post_page(**album([inside])), inside: Reply(JPEG, 'image/jpeg')})
        self.assertEqual(([], [POST]), (shots, asked))
        for page in (Reply(b'<html></html>', 'text/html'), post_page(), Reply(status=403)):
            self.assertEqual([], self.pictures(PLAYER, {POST: page})[0])
        self.assertEqual('https://nottiktok.com/player/v1/' + ID, video_frames._tiktok_page('https://nottiktok.com/player/v1/' + ID))

    def test_shared_post_is_recognized_in_the_conversation(self):
        kind, refs = media_input([dict(type='file', payload=dict(url=PLAYER))])
        self.assertEqual(('video', [PLAYER]), (kind, refs))
        observe = ImageObserver(Mock(), lambda shot, _: dict(product_found=True, product_id='P1', confidence=95))
        pages = {POST: post_page(**album(PHOTOS)), **{url: Reply(JPEG + url.encode(), 'image/jpeg') for url in PHOTOS}}
        with patch.object(video_frames.requests, 'get', side_effect=site(pages)):
            seen = observe(Scope('baraah-kids', 'zernio', 'a', 's'), kind, refs, [])
        self.assertEqual(('matched', ['P1']), (seen['status'], seen['product_ids']))

    def test_link_wrapped_by_messenger_opens_the_post_not_the_leaving_page(self):
        short = 'https://vt.tiktok.com/ZSabc/'
        wrapped = f'https://l.facebook.com/l.php?u={quote(short, safe="")}&h=token&s=1'
        self.assertEqual(('video', [wrapped]), media_input([dict(type='file', payload=dict(url=wrapped))]))
        self.assertEqual([short], video_frames.links('شوفي ' + wrapped))
        shots, asked = self.pictures(wrapped, {
            short: Reply(status=301, location=POST), POST: post_page(**album(PHOTOS[:1])), PHOTOS[0]: Reply(JPEG, 'image/jpeg')})
        self.assertEqual((1, [short, POST, PHOTOS[0]]), (len(shots), asked))
        for inside in ('http://169.254.169.254/', 'https://internal.example/a.jpg', 'file:///etc/passwd'):
            hidden = f'https://l.facebook.com/l.php?u={quote(inside, safe="")}'
            self.assertNotIn(inside, self.pictures(hidden, {inside: Reply(JPEG, 'image/jpeg')})[1])

    def test_waiting_customer_needs_two_agreeing_pictures_only(self):
        looks = []
        def match(answers):
            looks.clear()
            def look(shot, _):
                looks.append(shot)
                return dict(product_found=bool(answers[shot]), product_id=answers[shot], confidence=95)
            return look
        same = dict(a='P1', b='P1', c='P1', d='P1')
        self.assertEqual(['P1'], video_frames.identify('abcd', match(same), [], quick=True)['product_ids'])
        self.assertEqual(['a', 'd'], looks)
        video_frames.identify('abcd', match(same), [])
        self.assertEqual(4, len(looks))
        mixed = video_frames.identify('abcd', match(dict(same, d='P2')), [], quick=True)
        self.assertEqual({'P1', 'P2'}, set(mixed['product_ids']))
        self.assertEqual(4, len(looks))


class ParallelCatalogueTests(unittest.TestCase):
    PRODUCTS = [dict(product_id=f'P{n:02}', product_name=f'موديل {n}', score=0, colors='', image_urls=['x']) for n in range(6)]

    def look(self, answer):
        batches = [dict(model='google/gemini-3.8-flash', messages=[{}, dict(content=[
            dict(type='text', text='PRODUCT_CANDIDATE:\n' + json.dumps(dict(product_id=p['product_id'])))])]) for p in self.PRODUCTS]
        running, most, lock = [0], [0], threading.Lock()
        def post(url, **kwargs):
            pid = json.loads(kwargs['json']['messages'][-1]['content'][0]['text'].split('\n', 1)[1])['product_id']
            with lock:
                running[0] += 1; most[0] = max(most[0], running[0])
            time.sleep(.05)
            with lock:
                running[0] -= 1
            return answer(pid)
        with m.app.app_context(), patch.object(m, 'OPENROUTER_KEY', 'synthetic-test-only'), \
             patch.object(m.vision_payload, 'image_url', return_value='data:,'), \
             patch.object(m, '_image_ref_for_openrouter', return_value='x'), \
             patch.object(m.vision_payload, 'request_batches', return_value=batches), \
             patch.object(m, 'record_response_usage') as usage, patch.object(m.ai_transport, 'post', side_effect=post):
            result = m.confirm_with_vision('data:image/jpeg;base64,AA==', self.PRODUCTS, catalog_model='google/gemini-3.8-flash')
        return result, most[0], usage.call_count

    @staticmethod
    def reply(pid):
        response = Mock(status_code=200)
        response.json.return_value = dict(choices=[dict(finish_reason='stop', message=dict(content=json.dumps(
            dict(product_id=pid, observed_color=''))))])
        return response

    def test_batches_run_together_and_the_match_is_kept(self):
        result, together, logged = self.look(lambda pid: self.reply(pid if pid == 'P04' else 'NONE'))
        self.assertTrue(result['product_found'], result)
        self.assertEqual('P04', result['product_id'])
        self.assertEqual(m.VISION_PARALLEL_BATCHES, together)
        self.assertEqual(6, logged)

    def test_a_failed_batch_is_a_service_failure_not_a_missing_model(self):
        def answer(pid):
            if pid == 'P03':
                raise m.requests.ConnectionError('offline')
            return self.reply('NONE')
        result, _, _ = self.look(answer)
        self.assertFalse(result['product_found'])
        self.assertTrue(result['service_error'], result)


if __name__ == '__main__':
    unittest.main()
