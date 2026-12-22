"""Task 5 acceptance tests: answer-first guard, known_facts, post-sale detector, bulk guard & Kurdish (Dec 22 spec)."""
import unittest
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from account_app import app as m
from account_app.sales_runtime.known_facts import (
    detect_post_sale_intent, extract_answer_first_topics, is_kurdish,
    kurdish_instruction, missing_answer_topics, reasked_known_fact, update_known_facts,
)
from account_app.tests import test_sales_runtime_handoff_replay as replay_fixtures


class KnownFactsAndAnswerFirstUnitTests(unittest.TestCase):
    def test_known_facts_extracts_and_updates_latest_values(self):
        state = {'cart': [], 'contact': {}}
        kf = update_known_facts(state, 'عندي بنت عمرها 5 سنوات اريد لون وردي')
        self.assertEqual([{'age_months': 60, 'gender': 'girl', 'label': 'بنتي'}], kf['children'])
        self.assertIn('وردي', kf['colors'])
        self.assertFalse(kf['phone_present'])
        kf2 = update_known_facts(state, 'بغداد الكرادة 07801234567')
        self.assertEqual('بغداد', kf2['province'])
        self.assertTrue(kf2['phone_present'])

    def test_reasked_known_fact_detects_age_color_and_province(self):
        kf = {'children': [{'age_months': 60, 'gender': 'girl'}], 'colors': ['وردي'], 'province': 'بغداد'}
        self.assertEqual('age', reasked_known_fact('شكد عمر الطفل؟', kf))
        self.assertEqual('color', reasked_known_fact('يا لون تختارين عيوني؟', kf))
        self.assertEqual('province', reasked_known_fact('من يا محافظة؟', kf))
        self.assertIsNone(reasked_known_fact('دزّيلي رقم الموبايل حتى أثبتلج الحجز؟', kf))

    def test_kurdish_detection_and_instructions(self):
        self.assertTrue(is_kurdish('سڵاو، نرخی ئەم فستانە چەندە؟'))
        self.assertTrue(is_kurdish('بە چەندە بۆ تەمەن 5؟'))
        self.assertFalse(is_kurdish('شكد سعره لعمر 5 سنوات؟'))
        self.assertIn('بعربي عراقي', kurdish_instruction('arabic'))
        self.assertIn('بالكردية', kurdish_instruction('kurdish'))

    def test_answer_first_topic_extractor_and_missing_detector(self):
        topics = extract_answer_first_topics('هل يتوفر بألوان أخرى؟ وكم سعر 3 سنوات؟')
        self.assertIn('color_options', topics)
        self.assertIn('price', topics)
        self.assertEqual({'color_options', 'price'}, set(missing_answer_topics('أهلاً حبيبتي منورة 🌷', topics)))
        self.assertEqual([], missing_answer_topics('متوفر وردي وأبيض وسعره 15 ألف.', topics))


class AnswerFirstEntrypointTests(unittest.TestCase):
    setUp = replay_fixtures.HandoffReplayTests.setUp
    tearDown = replay_fixtures.HandoffReplayTests.tearDown
    replay = replay_fixtures.HandoffReplayTests.replay
    send = replay_fixtures.HandoffReplayTests.send
    text = replay_fixtures.HandoffReplayTests.text

    def test_colors_question_lists_available_colors_via_answer_first_retry(self):
        self.replay(store='baraah-kids', facts=dict(
            product_name='فستان اختبار', product_type='dresses',
            sizes='من 2 إلى 8 سنوات', colors='وردي، أبيض، سماوي', price='15000',
        ))
        calls = {'n': 0}

        class RetryWriter:
            structured_sales = False

            def __call__(self, ctx):
                calls['n'] += 1
                # Attempt 1 intentionally forgets to mention available colors
                return [dict(type='text', text='هلا حبيبتي، شنو اللون اللي ببالج؟')]

            def repair(self, ctx, prev, error):
                calls['n'] += 1
                assert 'color_options' in error, error
                return [dict(type='text', text='متوفر باللون الوردي والأبيض والسماوي 🌷 يا لون يعجبج؟')]

        self.decide.side_effect = None
        self.decide.return_value = dict(intent='continue')
        self.entry.responses.writer = RetryWriter()
        res, parts = self.send('هل يتوفر بألوان أخرى؟')
        self.assertEqual('continue', res['action'], res)
        self.assertEqual(2, calls['n'])
        reply = self.text(parts)
        self.assertIn('الوردي', reply)
        self.assertIn('الأبيض', reply)

    def test_price_for_age_3_includes_amount(self):
        self.replay(store='baraah-kids', facts=dict(
            product_name='تراك أطفال', product_type='tracksuits',
            sizes='من 2 إلى 8 سنوات', colors='وردي، أزرق', price='14000',
        ))
        res, parts = self.send('كم سعر 3 سنوات')
        self.assertEqual('continue', res['action'], res)
        self.assertIn('14', self.text(parts))

    def test_total_with_delivery_for_two_pieces_uses_offer_plus_delivery(self):
        self.replay(store='baraah-kids', facts=dict(
            product_name='تراك أطفال', product_type='tracksuits',
            sizes='من 2 إلى 8 سنوات', colors='وردي، أزرق', price='12000', offer='قطعتين ب20 الف',
        ), fee=5000)
        self.entry.responses.policy_loader = lambda _: {'delivery_fee': {'بغداد': 5000}}
        self.decide.side_effect = None
        self.decide.return_value = dict(intent='continue', changes=[dict(values=dict(product_id='P1', quantity=2))])
        res, parts = self.send('المجموع مع التوصيل لقطعتين')
        self.assertNotEqual('booked', res['action'])
        # 2 pieces offer = 20,000 + delivery 5,000 = 25,000!
        self.assertIn('25 ألف', self.text(parts))

    def test_remembered_age_prevents_reasking_age_in_later_reply(self):
        self.replay(store='baraah-kids', facts=dict(
            product_name='فستان اختبار', product_type='dresses',
            sizes='من 2 إلى 8 سنوات', colors='وردي، أبيض', price='15000',
        ))
        self.send('اريد لعمر 5 سنوات')
        state = self.entry.store.snapshot(self.scope)['data']
        self.assertEqual(60, state['known_facts']['children'][0]['age_months'])

        repaired = {'called': False}

        class ForgetfulWriter:
            structured_sales = False

            def __call__(self, ctx):
                self.ctx = ctx
                return [dict(type='text', text='سعره 15 ألف، شكد عمر الطفل؟')]

            def repair(self, ctx, prev, error):
                repaired['called'] = True
                return [dict(type='text', text='سعره 15 ألف ومتوفر وردي وأبيض، يا لون يعجبج؟')]

        w = ForgetfulWriter()
        self.decide.side_effect = None
        self.decide.return_value = dict(intent='continue')
        self.entry.responses.writer = w
        _, parts = self.send('شكد سعره؟')
        self.assertTrue(repaired['called'])
        self.assertNotIn('شكد عمر', self.text(parts))
        self.assertEqual(60, w.ctx['known_facts']['children'][0]['age_months'])

    def test_prior_order_complaint_routes_to_service_never_asks_child_age(self):
        self.replay(store='baraah-kids', facts=dict(
            product_name='فستان اختبار', product_type='dresses',
            sizes='من 2 إلى 8 سنوات', colors='وردي، أبيض', price='15000',
        ))
        # Seed prior order directly in orders table (even without order_id in runtime state)
        self.db.execute(
            """INSERT INTO orders(store_id, sender_id, phone, province, address, status, order_items, total_amount, created_at)
               VALUES('baraah-kids', 'replay', '07801234567', 'بغداد', 'الكرادة', 'new', '[]', 20000, '2026-12-20T10:00:00+03:00')"""
        )
        self.db.commit()
        res, parts = self.send('طلبي ما وصل', ad=False)
        self.assertEqual('order_tracking', res.get('reason'), res)
        reply = self.text(parts)
        self.assertIn('شركة التوصيل', reply)
        self.assertNotIn('عمر', reply)

    def test_kurdish_message_gets_nonempty_product_reply(self):
        self.replay(store='baraah-kids', facts=dict(
            product_name='فستان كروهات', product_type='dresses',
            sizes='من 2 إلى 8 سنوات', colors='وردي، أحمر', price='12000',
        ))
        res, parts = self.send('سڵاو، نرخی ئەم فستانە چەندە؟')
        self.assertEqual('continue', res['action'], res)
        reply = self.text(parts)
        self.assertTrue(reply.strip())
        self.assertIn('فستان كروهات', reply)
        self.assertIn('12', reply)


if __name__ == '__main__':
    unittest.main()
