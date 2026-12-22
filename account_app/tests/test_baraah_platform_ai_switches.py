"""Per-platform AI toggle buttons (Facebook, Instagram, TikTok, All) strictly for baraah-kids."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from account_app import app as m, baraah
from account_app.sales_runtime import live as sales_live


class BaraahPlatformAISwitchesTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.old_db = m.DB_PATH
        m.DB_PATH = str(Path(self.temp.name) / 'baraah-platform-ai.db')
        m.init_db()
        self.ctx = m.app.app_context()
        self.ctx.push()
        self.db = m.get_db()
        m.ensure_store(self.db, baraah.STORE_ID, baraah.STORE_NAME)
        m.ensure_store(self.db, 'khuyoot', 'خيوط')

        self.fb_sender = f'{baraah.STORE_ID}::zn-fb-1'
        self.ig_sender = f'{baraah.STORE_ID}::zn-ig-1'
        self.tt_sender = f'{baraah.STORE_ID}::zn-tt-1'
        self.khuyoot_sender = 'khuyoot::cw-1-1'

        tok = m._current_store_id.set(baraah.STORE_ID)
        try:
            m.get_or_create_customer(self.db, self.fb_sender, 'page-fb', 'facebook')
            m.get_or_create_customer(self.db, self.ig_sender, 'page-ig', 'instagram')
            m.get_or_create_customer(self.db, self.tt_sender, 'page-tt', 'tiktok')
        finally:
            m._current_store_id.reset(tok)

        tok_k = m._current_store_id.set('khuyoot')
        try:
            m.get_or_create_customer(self.db, self.khuyoot_sender, 'page-k', 'instagram')
        finally:
            m._current_store_id.reset(tok_k)

        for sender in (self.fb_sender, self.ig_sender, self.tt_sender, self.khuyoot_sender):
            self.db.execute(
                "INSERT INTO followups(sender_id,stage,status,scheduled_at) VALUES(?,'conversation','pending',?)",
                (sender, m.now_baghdad_iso()),
            )
        self.db.commit()

        self.client = m.app.test_client()
        with self.client.session_transaction() as sess:
            sess['dashboard_authenticated'] = True

    def tearDown(self):
        self.ctx.pop()
        m.DB_PATH = self.old_db
        self.temp.cleanup()

    def test_platform_ai_exposed_only_for_baraah_kids(self):
        stores = {s['store_id']: s for s in self.client.get('/api/stores').json['stores']}
        self.assertIn('platform_ai', stores[baraah.STORE_ID])
        self.assertEqual(
            {'all': True, 'facebook': True, 'instagram': True, 'tiktok': True},
            stores[baraah.STORE_ID]['platform_ai'],
        )
        self.assertNotIn('platform_ai', stores['khuyoot'])
        self.assertNotIn('platform_ai', stores['default'])

        # Reject per-platform toggle on any store other than baraah-kids
        bad = self.client.post('/api/stores/khuyoot/ai', json={'platform': 'instagram', 'enabled': False})
        self.assertEqual(400, bad.status_code)
        self.assertTrue(m.is_ai_enabled(self.db, 'khuyoot'))

    def test_disable_instagram_only_pauses_instagram_in_baraah_kids(self):
        resp = self.client.post(
            f'/api/stores/{baraah.STORE_ID}/ai',
            json={'platform': 'instagram', 'enabled': False},
        )
        self.assertEqual(200, resp.status_code, resp.json)
        self.assertTrue(resp.json['ai_enabled'])
        self.assertEqual(1, resp.json['cancelled_followups'])
        self.assertEqual(
            {'all': False, 'facebook': True, 'instagram': False, 'tiktok': True},
            resp.json['platform_ai'],
        )

        # Followups cancelled ONLY for baraah-kids Instagram customer
        statuses = dict(self.db.execute('SELECT sender_id, status FROM followups'))
        self.assertEqual('cancelled', statuses[self.ig_sender])
        self.assertEqual('pending', statuses[self.fb_sender])
        self.assertEqual('pending', statuses[self.tt_sender])
        self.assertEqual('pending', statuses[self.khuyoot_sender])

        # Runtime/platform check isolates Instagram only
        self.assertFalse(m.is_platform_ai_enabled(self.db, baraah.STORE_ID, sender_id=self.ig_sender))
        self.assertTrue(m.is_platform_ai_enabled(self.db, baraah.STORE_ID, sender_id=self.fb_sender))
        self.assertTrue(m.is_platform_ai_enabled(self.db, baraah.STORE_ID, sender_id=self.tt_sender))
        self.assertTrue(m.is_platform_ai_enabled(self.db, 'khuyoot', sender_id=self.khuyoot_sender))

        # Delivery guard blocks Instagram auto-send while allowing Facebook
        tok = m._current_store_id.set(baraah.STORE_ID)
        try:
            with patch.object(m, 'send_text_to_facebook', return_value=True) as send:
                self.assertFalse(m.send_webhook_result_to_facebook(
                    {'sender_id': self.ig_sender, 'platform': 'instagram', 'reply': 'هلا عيوني'}
                ))
                send.assert_not_called()
        finally:
            m._current_store_id.reset(tok)

        # sales_runtime.live.process stops Instagram with ai_disabled and records priority review
        tok = m._current_store_id.set(baraah.STORE_ID)
        try:
            inc_id = m.save_message(self.db, self.ig_sender, 'incoming', 'text', 'شكد سعره؟', None, None, None, {})
            row = {
                'sender_id': self.ig_sender, 'store_id': baraah.STORE_ID,
                'channel': 'zernio', 'account_id': 'acc-ig', 'handled_id': 0, 'control_revision': 1,
            }
            with patch.object(sales_live, 'configured', return_value=True):
                res = sales_live.process(m, self.db, row, inc_id)
            self.assertEqual('ai_disabled', res['reason'])
            self.assertIsNotNone(res.get('human_review_id'))
        finally:
            m._current_store_id.reset(tok)

    def test_all_off_then_enable_single_platform_keeps_others_off(self):
        off_all = self.client.post(
            f'/api/stores/{baraah.STORE_ID}/ai',
            json={'platform': 'all', 'enabled': False},
        )
        self.assertEqual(200, off_all.status_code)
        self.assertFalse(off_all.json['ai_enabled'])
        self.assertEqual(
            {'all': False, 'facebook': False, 'instagram': False, 'tiktok': False},
            off_all.json['platform_ai'],
        )

        # Enable ONLY TikTok -> Facebook & Instagram stay OFF, master ai_enabled turns ON
        on_tt = self.client.post(
            f'/api/stores/{baraah.STORE_ID}/ai',
            json={'platform': 'tiktok', 'enabled': True},
        )
        self.assertEqual(200, on_tt.status_code)
        self.assertTrue(on_tt.json['ai_enabled'])
        self.assertEqual(
            {'all': False, 'facebook': False, 'instagram': False, 'tiktok': True},
            on_tt.json['platform_ai'],
        )
        self.assertTrue(m.is_platform_ai_enabled(self.db, baraah.STORE_ID, sender_id=self.tt_sender))
        self.assertFalse(m.is_platform_ai_enabled(self.db, baraah.STORE_ID, sender_id=self.fb_sender))
        self.assertFalse(m.is_platform_ai_enabled(self.db, baraah.STORE_ID, sender_id=self.ig_sender))

        # Turning OFF the last remaining platform flips master ai_enabled OFF too
        off_tt = self.client.post(
            f'/api/stores/{baraah.STORE_ID}/ai',
            json={'platform': 'tiktok', 'enabled': False},
        )
        self.assertEqual(200, off_tt.status_code)
        self.assertFalse(off_tt.json['ai_enabled'])
        self.assertEqual(
            {'all': False, 'facebook': False, 'instagram': False, 'tiktok': False},
            off_tt.json['platform_ai'],
        )

        # Enable all -> all 3 platforms ON
        on_all = self.client.post(
            f'/api/stores/{baraah.STORE_ID}/ai',
            json={'platform': 'all', 'enabled': True},
        )
        self.assertEqual(200, on_all.status_code)
        self.assertTrue(on_all.json['ai_enabled'])
        self.assertEqual(
            {'all': True, 'facebook': True, 'instagram': True, 'tiktok': True},
            on_all.json['platform_ai'],
        )


if __name__ == '__main__':
    unittest.main()
