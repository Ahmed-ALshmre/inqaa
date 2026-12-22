"""Task 8 acceptance tests: anti-fake-scarcity, anti-repetition, single-question, moderation & prompts (Dec 22 spec)."""
import unittest

from account_app.sales_runtime import copy_guard, gateway
from account_app.tests import test_sales_runtime_handoff_replay as replay_fixtures


class StyleGuardUnitTests(unittest.TestCase):
    def test_strips_fake_scarcity_without_low_warehouse_stock(self):
        for raw in (
            'سعره 15 ألف والكمية محدودة، يا لون يعجبج؟',
            'متوفر قبل النفاذ، يا قياس تلبسين؟',
            'آخر قطع متوفرة، تحبين أثبتلج؟',
            'العرض ينتهي اليوم، يا لون تختارين؟',
        ):
            cleaned = copy_guard.strip_fake_scarcity(raw, allow_low_stock=False)
            self.assertNotIn('محدودة', cleaned)
            self.assertNotIn('النفاذ', cleaned)
            self.assertNotIn('آخر قطع', cleaned)
            self.assertNotIn('العرض ينتهي', cleaned)
        # Allowed ONLY when warehouse stock numerically proves < 3
        self.assertTrue(copy_guard.has_verified_low_stock(variant_stock=[{'color': 'أسود', 'size': '120', 'quantity': 2}]))
        self.assertFalse(copy_guard.has_verified_low_stock(variant_stock=[{'color': 'أسود', 'size': '120', 'quantity': 5}]))
        kept = copy_guard.strip_fake_scarcity('آخر قطع متوفرة، يا لون؟', allow_low_stock=True)
        self.assertIn('آخر قطع', kept)

    def test_single_question_guard_keeps_only_one_question(self):
        parts = [dict(type='text', text='متوفر وردي وأبيض، لأي عمر؟ ويا لون يعجبج؟')]
        fixed = copy_guard.enforce_single_question(parts)
        self.assertEqual(1, fixed[0]['text'].count('؟'))

    def test_repetition_detector_flags_identical_reply_in_last_five(self):
        recent = [{'text': 'سعر الفستان 15 ألف ومتوفر بألوان وردي وأبيض، يا لون يعجبج؟'}]
        self.assertTrue(copy_guard.is_repetitive_reply('سعر الفستان 15 ألف ومتوفر بألوان وردي وأبيض، يا لون يعجبج؟', recent))
        self.assertFalse(copy_guard.is_repetitive_reply('التوصيل 5 آلاف لكل المحافظات، دزّيلي العنوان؟', recent))

    def test_pet_name_and_emoji_moderation(self):
        recent = [
            {'text': 'هلا حبيبتي سعره 15 ألف 🌷'},
            {'text': 'عيوني متوفر وردي 🌹'},
        ]
        parts = [dict(type='text', text='حبيبتي القياس متوفر 🌷')]
        mod = copy_guard.moderate_pet_names_and_emojis(parts, recent)
        self.assertNotIn('حبيبتي', mod[0]['text'])
        self.assertNotIn('🌷', mod[0]['text'])

    def test_short_customer_message_mirrors_to_at_most_two_bubbles(self):
        parts = [
            dict(type='text', text='سعره 15 ألف.'),
            dict(type='text', text='ومتوفر وردي وأبيض.'),
            dict(type='text', text='لأي عمر؟'),
        ]
        mirrored = copy_guard.mirror_short_customer_bubbles(parts, 'شكد سعره؟')
        self.assertLessEqual(len(mirrored), 2)

    def test_default_system_prompts_include_four_mandatory_rules(self):
        for rule in (
            'أجب ثم اقترح ثم اسأل سؤالاً واحداً',
            'عند عدم التوفر اقترح بديلاً متوفراً دائماً',
            'عند وصول الرقم والعنوان والسلة مكتملة، ثبّت فوراً',
            'لا ندرة ولا خصم غير مسجّل',
        ):
            self.assertIn(rule, gateway.INSTRUCTIONS)
            self.assertIn(rule, gateway.SALES_WORDING)


class StyleGuardEntrypointTests(unittest.TestCase):
    setUp = replay_fixtures.HandoffReplayTests.setUp
    tearDown = replay_fixtures.HandoffReplayTests.tearDown
    replay = replay_fixtures.HandoffReplayTests.replay
    send = replay_fixtures.HandoffReplayTests.send
    text = replay_fixtures.HandoffReplayTests.text

    def test_repetitive_writer_output_triggers_regeneration_and_strips_scarcity(self):
        self.replay(store='baraah-kids', facts=dict(
            product_name='فستان اختبار', product_type='dresses',
            sizes='من 2 إلى 8 سنوات', colors='وردي، أبيض', price='15000',
        ))
        self.decide.side_effect = None
        self.decide.return_value = dict(intent='continue')
        rep_state = {'turn': 0, 'repaired': False}

        class RepeatingWriter:
            structured_sales = False

            def __call__(self, ctx):
                rep_state['turn'] += 1
                # Emit fake scarcity + identical wording on turn 2
                return [dict(type='text', text='سعره 15 ألف والكمية محدودة، لأي عمر؟')]

            def repair(self, ctx, prev, error):
                rep_state['repaired'] = True
                return [dict(type='text', text='سعر الفستان 15 ألف ومتوفر وردي وأبيض، تحبين تحددين اللون؟')]

        self.entry.responses.writer = RepeatingWriter()
        _, out1 = self.send('شكد سعره؟')
        self.assertNotIn('محدودة', self.text(out1))
        _, out2 = self.send('بعد متوفر؟')
        self.assertTrue(rep_state['repaired'])
        self.assertNotEqual(self.text(out1), self.text(out2))


if __name__ == '__main__':
    unittest.main()
