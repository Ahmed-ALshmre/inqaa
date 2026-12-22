"""Task 3 acceptance tests: no trivial stops, missing-fact continue, image/tracking/retry/voice (Dec 22 spec)."""
import json
import unittest
from unittest.mock import Mock, patch

from account_app import app as m, inbound_voice
from account_app.sales_runtime import live
from account_app.sales_runtime.contracts import DecisionUnavailable
from account_app.sales_runtime.light_turns import classify_light_turn
from account_app.tests import test_sales_runtime_handoff_replay as replay_fixtures
from account_app.tests import test_sales_runtime_live as live_fixtures


class NoTrivialStopsEntrypointTests(unittest.TestCase):
    setUp = replay_fixtures.HandoffReplayTests.setUp
    tearDown = replay_fixtures.HandoffReplayTests.tearDown
    replay = replay_fixtures.HandoffReplayTests.replay
    send = replay_fixtures.HandoffReplayTests.send
    text = replay_fixtures.HandoffReplayTests.text

    def test_classifier_handles_all_light_turn_kinds(self):
        self.assertEqual('greeting', classify_light_turn('السلام عليكم'))
        self.assertEqual('thanks', classify_light_turn('شكراً حبيبتي'))
        self.assertEqual('ack', classify_light_turn('تمام'))
        self.assertEqual('ping', classify_light_turn('الووو'))
        self.assertEqual('ping', classify_light_turn('؟'))
        self.assertEqual('emoji_or_sticker', classify_light_turn('', 'sticker'))
        self.assertEqual('emoji_or_sticker', classify_light_turn('🌷👍'))
        self.assertIsNone(classify_light_turn('بغداد الكرادة 07801234567'))
        self.assertIsNone(classify_light_turn('شكد سعره عمر 5؟'))

    def test_greeting_during_model_outage_uses_local_template_no_review(self):
        self.replay(store='baraah-kids', facts=dict(
            product_name='تراك اختبار بناتي', product_type='tracksuits',
            sizes='من 2 إلى 8 سنوات', colors='وردي، أسود', price='15000',
        ))
        result, parts = self.send('السلام عليكم')
        self.assertEqual('continue', result['action'], result)
        reply_text = self.text(parts)
        self.assertTrue(reply_text, parts)
        self.assertIn('تراك اختبار بناتي', reply_text)
        self.backup.advise.assert_not_called()
        self.assertEqual('active', self.entry.store.snapshot(self.scope)['data']['control_mode'])
        self.assertEqual(0, self.db.execute("SELECT COUNT(*) FROM human_reviews WHERE status='pending'").fetchone()[0])

    def test_sticker_without_context_sends_no_reply_and_no_review(self):
        self.replay(store='baraah-kids')
        result, parts = self.send('', kind='sticker', ad=False)
        self.assertEqual('skipped', result['action'], result)
        self.assertEqual([], parts)
        self.assertEqual(0, self.db.execute("SELECT COUNT(*) FROM human_reviews WHERE status='pending'").fetchone()[0])

    def test_tamam_after_price_asks_for_phone_and_address(self):
        self.replay(store='baraah-kids', facts=dict(
            product_name='فستان اختبار', product_type='dresses',
            sizes='من 2 إلى 8 سنوات', colors='وردي، أبيض', price='15000',
        ))
        self.entry.responses.writer = lambda ctx: [dict(type='text', text='سعره 15 ألف، يناسبج؟')]
        # Select item first so cart has product+color+age
        self.send('اريد وردي عمر 5 سنوات')
        # Now price was shown / cart ready; customer replies bare "تمام" while model fails
        self.decide.side_effect = DecisionUnavailable('offline')
        self.entry.responses.writer = replay_fixtures.OfflineWriter()
        result, parts = self.send('تمام')
        self.assertEqual('continue', result['action'], result)
        reply = self.text(parts)
        self.assertTrue(any(w in reply for w in ('رقم', 'موبايل')), reply)
        self.assertIn('العنوان', reply)
        self.assertEqual(0, self.db.execute("SELECT COUNT(*) FROM human_reviews WHERE status='pending'").fetchone()[0])

    def test_missing_fact_records_question_and_continues_selling_active(self):
        self.replay(store='baraah-kids', facts=dict(
            product_name='فستان اختبار', product_type='dresses',
            sizes='من 2 إلى 8 سنوات', colors='وردي، أبيض', price='15000',
            measurements='', description='', notes='',
        ))
        result, parts = self.send('شكد طولها؟')
        self.assertEqual('continue', result['action'], result)
        self.assertEqual('active', self.entry.store.snapshot(self.scope)['data']['control_mode'])
        self.assertEqual(1, self.db.execute("SELECT COUNT(*) FROM product_questions WHERE topic='length'").fetchone()[0])
        self.assertEqual(1, self.db.execute("SELECT COUNT(*) FROM human_reviews WHERE status='pending'").fetchone()[0])
        reply = self.text(parts)
        self.assertIn('أتأكدلج', reply)

    def test_unknown_image_replies_with_candidates_and_text_followup_answers_price(self):
        self.replay(store='baraah-kids', facts=dict(
            product_name='قمصلة اختبار', product_type='outerwear',
            sizes='من 3 إلى 8 سنوات', colors='أزرق، أسود', price='18000',
            image_url='https://catalog.test/coat.jpg',
        ))
        res1, parts1 = self.send('', kind='image', refs=['unknown-photo-1'], ad=False)
        self.assertEqual('media_unresolved', res1['action'], res1)
        self.assertIn('هاي الصورة من يا موديل', self.text(parts1))
        self.assertTrue(any(p.get('type') == 'image' for p in parts1), parts1)
        self.assertEqual('active', self.entry.store.snapshot(self.scope)['data']['control_mode'])

        # Repeating exact same image does not repeat the image question.
        _, parts_dup = self.send('', kind='image', refs=['unknown-photo-1'], ad=False)
        self.assertEqual([], parts_dup)

        # Follow-up text turn answers with price / candidates instead of silence.
        res2, parts2 = self.send('عمر 5 شكد السعر', ad=False)
        self.assertEqual('continue', res2['action'], res2)
        reply2 = self.text(parts2)
        self.assertTrue(reply2, parts2)
        self.assertIn('18', reply2)
        self.assertEqual('active', self.entry.store.snapshot(self.scope)['data']['control_mode'])

    def test_order_tracking_reassures_without_freezing_next_sale(self):
        self.replay(store='baraah-kids', facts=dict(
            product_name='تراك اختبار', product_type='tracksuits',
            sizes='من 2 إلى 8 سنوات', colors='وردي، أسود', price='15000',
        ))
        # Seed a prior order
        self.send('اريد وردي عمر 5 سنوات\n07801234567\nبغداد الكرادة قرب ساحة كهرمانة')
        self.assertEqual(1, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

        res_track, parts_track = self.send('طلبي ما وصل')
        self.assertEqual('order_tracking', res_track.get('reason'), res_track)
        self.assertEqual('continue', res_track['action'], res_track)
        self.assertIn('شركة التوصيل', self.text(parts_track))
        self.assertEqual('active', self.entry.store.snapshot(self.scope)['data']['control_mode'])
        self.assertEqual(1, self.db.execute("SELECT COUNT(*) FROM human_reviews WHERE status='pending'").fetchone()[0])

        # Subsequent buying message still works (not frozen!).
        self.entry.responses.writer = lambda ctx: [dict(type='text', text='متوفر لعمر 4 سنوات، يا لون يعجبج؟')]
        res_buy, parts_buy = self.send('اريد قطعة ثانية لعمر 4')
        self.assertNotEqual('human', res_buy['action'], res_buy)
        self.assertEqual('active', self.entry.store.snapshot(self.scope)['data']['control_mode'])

    def test_exchange_and_cancellation_still_pause_for_staff(self):
        self.replay(store='baraah-kids')
        res_ex, _ = self.send('اريد استبدال القطعة')
        self.assertEqual('human', res_ex['action'])
        self.assertEqual('exchange_or_return', res_ex['reason'])
        self.assertEqual('human', self.entry.store.snapshot(self.scope)['data']['control_mode'])


class ServiceFailureAndVoiceLiveTests(unittest.TestCase):
    sender = live_fixtures.LiveSalesRuntimeTests.sender
    phone = live_fixtures.LiveSalesRuntimeTests.phone
    address = live_fixtures.LiveSalesRuntimeTests.address
    setUp = live_fixtures.LiveSalesRuntimeTests.setUp
    post = live_fixtures.LiveSalesRuntimeTests.post
    start_patch = live_fixtures.LiveSalesRuntimeTests.start_patch
    incoming = live_fixtures.LiveSalesRuntimeTests.incoming
    work = live_fixtures.LiveSalesRuntimeTests.work
    model_response = staticmethod(live_fixtures.LiveSalesRuntimeTests.model_response)

    def test_service_failure_schedules_45s_retry_then_one_wait_message_and_review(self):
        outage = Mock(status_code=503)
        outage.json.return_value = {'error': {'message': 'unavailable'}}
        with patch.object(m.ai_transport, 'post', return_value=outage):
            self.incoming(301, 'اريد تفاصيل عن التراك اللي بالاعلان')
            _, res1 = self.work()
        self.assertTrue(res1.get('retry_scheduled'), res1)
        self.transport.assert_not_called()
        with m.app.app_context():
            db = m.get_db()
            self.assertEqual(0, db.execute("SELECT COUNT(*) FROM human_reviews WHERE status='pending'").fetchone()[0])
            retry_job = db.execute(
                "SELECT payload, available_at, created_at FROM ai_jobs WHERE sender_id=? AND status='queued' ORDER BY rowid DESC LIMIT 1",
                (self.sender,),
            ).fetchone()
            self.assertIsNotNone(retry_job)
            self.assertGreaterEqual(retry_job['available_at'] - retry_job['created_at'], 40)
            payload = json.loads(retry_job['payload'])
            self.assertEqual(1, payload['retry_attempt'])
            self.assertTrue(payload['use_backup_model'])

        # Second failure: sends ONE wait message, then creates 1 human review.
        with patch.object(m.ai_transport, 'post', return_value=outage):
            _, res2 = self.work()
        self.assertTrue(res2.get('needs_human'), res2)
        self.assertTrue(res2.get('wait_message_sent'), res2)
        sent_texts = [call.args[2][0]['text'] for call in self.transport.call_args_list if call.args[2][0].get('type') == 'text']
        self.assertEqual(['ثواني حبيبتي وأرجعلج 🌷'], sent_texts)
        with m.app.app_context():
            db = m.get_db()
            self.assertEqual(1, db.execute("SELECT COUNT(*) FROM human_reviews WHERE status='pending'").fetchone()[0])
            self.assertTrue(m.is_customer_ai_enabled(db, self.sender))

    def test_unclear_voice_sends_one_clarify_reply_and_keeps_review(self):
        with m.app.app_context():
            db = m.get_db()
            res = inbound_voice.handoff(
                m, db, {'sender_id': self.sender, 'store_id': 'khuyoot', 'text': ''}, 'صوت غير واضح',
            )
            self.assertEqual('حبيبتي ما وصلني الصوت واضح، تگدرين تكتبيلي؟', res['reply'])
            self.assertEqual(1, db.execute("SELECT COUNT(*) FROM human_reviews WHERE sender_id=? AND status='pending'", (self.sender,)).fetchone()[0])
            self.assertTrue(m.is_customer_ai_enabled(db, self.sender))


if __name__ == '__main__':
    unittest.main()
