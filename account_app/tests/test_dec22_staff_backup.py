"""Task 6 acceptance tests: Staff backup mode & Zernio staff echo capture (Dec 22 spec)."""
import hashlib
import hmac
import json
import os
import unittest
from unittest.mock import patch

from account_app import app as m, zernio
from account_app.tests import test_sales_runtime_live as live_fixtures


class StaffBackupAndZernioEchoTests(unittest.TestCase):
    sender = live_fixtures.LiveSalesRuntimeTests.sender
    phone = live_fixtures.LiveSalesRuntimeTests.phone
    address = live_fixtures.LiveSalesRuntimeTests.address
    setUp = live_fixtures.LiveSalesRuntimeTests.setUp
    post = live_fixtures.LiveSalesRuntimeTests.post
    start_patch = live_fixtures.LiveSalesRuntimeTests.start_patch
    incoming = live_fixtures.LiveSalesRuntimeTests.incoming
    work = live_fixtures.LiveSalesRuntimeTests.work
    model_response = staticmethod(live_fixtures.LiveSalesRuntimeTests.model_response)

    def _configure_store_off_with_backup(self, minutes=5):
        with m.app.app_context():
            db = m.get_db()
            m.set_store_setting(db, 'ai_staff_backup_minutes', str(minutes), 'khuyoot')
            m.set_store_ai_enabled(db, 'khuyoot', False)

    def test_store_off_backup_5m_no_staff_reply_triggers_bot_and_resets_contextvar(self):
        self._configure_store_off_with_backup(minutes=5)
        self.incoming(601, 'شكد سعره؟')
        with m.app.app_context():
            db = m.get_db()
            job = db.execute(
                "SELECT available_at, created_at, payload FROM ai_jobs WHERE sender_id=? AND status='queued' ORDER BY rowid DESC LIMIT 1",
                (self.sender,),
            ).fetchone()
            self.assertIsNotNone(job)
            self.assertGreaterEqual(job['available_at'] - job['created_at'], 295)
            self.assertTrue(json.loads(job['payload']).get('staff_backup'))

        with patch.object(
            m.ai_transport, 'post',
            side_effect=[
                self.model_response(dict(intent='continue', changes=[], contact={})),
                self.model_response({'parts': [{'type': 'text', 'text': 'أهلاً حبيبتي، سعره {{unit_price}}، شنو قياسج؟'}]}),
            ],
        ):
            _, result = self.work()
        self.assertTrue(result.get('ok'), result)
        self.assertTrue(self.transport.called)
        # ContextVar MUST reset after the job so is_ai_enabled returns real store setting (False)!
        with m.app.app_context():
            db = m.get_db()
            tok = m._current_store_id.set('khuyoot')
            try:
                self.assertFalse(m.is_ai_enabled(db))
            finally:
                m._current_store_id.reset(tok)

    def test_zernio_staff_echo_before_backup_deadline_stops_bot(self):
        self._configure_store_off_with_backup(minutes=5)
        self.incoming(602, 'شكد سعره؟')
        # Simulate Zernio outgoing staff reply arriving before backup runs.
        with m.app.app_context():
            db = m.get_db()
            saved = zernio._record_zernio_staff_echo(
                m, db, 'khuyoot', self.sender, 'acc-1',
                {'id': 'z-staff-msg-1', 'platformMessageId': 'pm-staff-1', 'direction': 'outgoing', 'text': 'سعره 15 ألف عيوني'},
                '2026-12-22T12:00:00+00:00',
            )
            self.assertTrue(saved)
            # Duplicate echo must not save twice!
            dup = zernio._record_zernio_staff_echo(
                m, db, 'khuyoot', self.sender, 'acc-1',
                {'id': 'z-staff-msg-1', 'platformMessageId': 'pm-staff-1', 'direction': 'outgoing', 'text': 'سعره 15 ألف عيوني'},
                '2026-12-22T12:00:00+00:00',
            )
            self.assertFalse(dup)
        self.transport.reset_mock()
        _, result = self.work()
        self.assertEqual('staff_replied', result.get('reason'), result)
        self.transport.assert_not_called()

    def test_newer_customer_message_supersedes_older_backup_job(self):
        self._configure_store_off_with_backup(minutes=5)
        self.incoming(603, 'مرحبا')
        self.incoming(604, 'شكد سعره؟')
        with m.app.app_context():
            db = m.get_db()
            queued = db.execute(
                "SELECT id, payload FROM ai_jobs WHERE sender_id=? AND status='queued'",
                (self.sender,),
            ).fetchall()
            self.assertEqual(1, len(queued))
        with patch.object(
            m.ai_transport, 'post',
            side_effect=[
                self.model_response(dict(intent='continue', changes=[], contact={})),
                self.model_response({'parts': [{'type': 'text', 'text': 'سعره {{unit_price}} عيوني، يا قياس تلبسين؟'}]}),
            ],
        ):
            _, result = self.work()
        self.assertTrue(result.get('ok'), result)
        self.assertTrue(self.transport.called)

    def test_backup_minutes_zero_preserves_old_disabled_behavior(self):
        self._configure_store_off_with_backup(minutes=0)
        self.incoming(605, 'شكد سعره؟')
        self.transport.reset_mock()
        _, result = self.work()
        self.transport.assert_not_called()

    def test_manual_pause_never_triggers_staff_backup(self):
        self._configure_store_off_with_backup(minutes=5)
        with m.app.app_context():
            db = m.get_db()
            m.set_customer_ai_enabled(db, self.sender, False, reason='manual')
        self.incoming(606, 'شكد سعره؟')
        self.transport.reset_mock()
        _, result = self.work()
        self.transport.assert_not_called()

    def test_set_store_ai_disabled_preserves_pending_followups_when_backup_active(self):
        with m.app.app_context():
            db = m.get_db()
            tok = m._current_store_id.set('khuyoot')
            try:
                m.get_or_create_customer(db, self.sender, 'p1', 'facebook')
                db.execute(
                    """INSERT INTO followups(sender_id, stage, message_text, status, scheduled_at, created_at, meta_json)
                       VALUES(?, 'selection', 'متابعة', 'pending', '2099-01-01T12:00:00+03:00', '2026-12-22T10:00:00+03:00', '{}')""",
                    (self.sender,),
                )
                db.commit()
                m.set_store_setting(db, 'ai_staff_backup_minutes', '5', 'khuyoot')
                cancelled = m.set_store_ai_enabled(db, 'khuyoot', False)
                self.assertEqual(0, cancelled)
                pending = db.execute("SELECT COUNT(*) FROM followups WHERE sender_id=? AND status='pending'", (self.sender,)).fetchone()[0]
                self.assertEqual(1, pending)
            finally:
                m._current_store_id.reset(tok)

    def test_zernio_webhook_captures_synthetic_outgoing_staff_echo(self):
        acct_id = '6ae5a211aac0b00e5944b227'
        secret = 'test-zernio-secret'
        with patch.dict(os.environ, {
            'ZERNIO_BARAAH_KIDS_ENABLED': '1',
            'ZERNIO_WEBHOOK_SECRET': secret,
            'ZERNIO_ACCOUNTS': json.dumps({acct_id: {'store_id': 'baraah-kids', 'platform': 'facebook'}}),
        }):
            # Seed existing Zernio customer conversation (real staff echoes occur on existing threads)
            import hashlib
            sender_id = f"baraah-kids::zn-{acct_id}-{hashlib.sha256(b'999888777').hexdigest()[:32]}"
            with m.app.app_context():
                db = m.get_db()
                tok = m._current_store_id.set('baraah-kids')
                try:
                    m.get_or_create_customer(db, sender_id, f'zernio-{acct_id}', 'facebook')
                    db.execute(
                        'INSERT OR REPLACE INTO zernio_conversations VALUES(?,?,?,?,?,?)',
                        (sender_id, acct_id, 'conv-1', '999888777', 'facebook', 'baraah-kids'),
                    )
                    db.commit()
                finally:
                    m._current_store_id.reset(tok)
            payload = {
                'id': 'ev-staff-echo-1',
                'event': 'message.sent',
                'timestamp': '2026-12-22T12:00:00Z',
                'account': {'id': acct_id, 'platform': 'facebook'},
                'conversation': {'id': 'conv-1', 'participantId': '999888777'},
                'message': {
                    'id': 'zmsg-staff-99',
                    'platformMessageId': 'mid.staff.99',
                    'direction': 'outgoing',
                    'platform': 'facebook',
                    'text': 'أهلاً حبيبتي متوفر عمر 5',
                    'sentAt': '2026-12-22T12:00:00Z',
                },
            }
            raw = json.dumps(payload).encode()
            sig = hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
            resp = self.client.post('/zernio/webhook/baraah-kids', data=raw, content_type='application/json',
                                    headers={'X-Zernio-Signature': sig})
            self.assertEqual(200, resp.status_code, resp.get_json())
            self.assertTrue(resp.get_json().get('staff_echo'))
            self.assertTrue(resp.get_json().get('saved'))
            with m.app.app_context():
                db = m.get_db()
                row = db.execute(
                    "SELECT direction, text, raw_payload FROM messages WHERE text='أهلاً حبيبتي متوفر عمر 5'"
                ).fetchone()
                self.assertIsNotNone(row)
                self.assertEqual('outgoing', row['direction'])
                meta = json.loads(row['raw_payload'])
                self.assertEqual('staff', meta['sender_type'])
                self.assertEqual('zernio_inbox', meta['sent_via'])


if __name__ == '__main__':
    unittest.main()
