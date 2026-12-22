"""Task 9 acceptance tests: Second-item real offer, no repeat after refusal, two-children quote (Dec 22 spec)."""
import unittest

from account_app.sales_runtime.second_item import real_two_piece_offer
from account_app.tests import test_sales_runtime_handoff_replay as replay_fixtures


class SecondItemOfferTests(unittest.TestCase):
    setUp = replay_fixtures.HandoffReplayTests.setUp
    tearDown = replay_fixtures.HandoffReplayTests.tearDown
    replay = replay_fixtures.HandoffReplayTests.replay
    send = replay_fixtures.HandoffReplayTests.send
    text = replay_fixtures.HandoffReplayTests.text

    def test_first_item_selection_with_real_two_piece_offer_pitches_once_and_never_repeats_after_refusal(self):
        self.replay(
            store='baraah-kids',
            facts=dict(
                product_id='P1', product_name='تراك شتوي أطفال', product_type='tracksuits',
                sizes='من 2 إلى 8 سنوات', colors='وردي، أزرق', price='12000',
                offer='قطعتين ب20 الف', image_url='https://catalog.test/p1.jpg',
            ),
            fee=5000,
        )
        self.entry.responses.policy_loader = lambda _: {'delivery_fee': {'بغداد': 5000}}
        # Choose product + color + age -> triggers real 2-piece offer ONCE
        res1, parts1 = self.send('اريد وردي عمر 5 سنوات')
        self.assertEqual('continue', res1['action'], res1)
        reply1 = self.text(parts1)
        self.assertIn('20 ألف', reply1)
        self.assertIn('25 ألف', reply1)  # 20k + 5k delivery via pricing.py!
        self.assertTrue(any(p.get('second_item_offer') for p in parts1), parts1)
        self.assertTrue(any(p.get('type') == 'image' for p in parts1), parts1)

        # Customer declines the 2nd piece -> offer MUST NOT repeat!
        self.entry.responses.writer = lambda ctx: [dict(type='text', text='تدللين، دزّيلي رقم الموبايل والعنوان حتى أثبتلج قطعة وحدة؟')]
        self.decide.side_effect = None
        self.decide.return_value = dict(intent='buy', changes=[], contact={})
        res2, parts2 = self.send('لا بس وحدة')
        self.assertEqual('continue', res2['action'], res2)
        self.assertFalse(any(p.get('second_item_offer') for p in parts2), parts2)
        self.assertNotIn('قطعتين', self.text(parts2))

    def test_two_ages_proposes_two_pieces_with_exact_pricing_total(self):
        self.replay(
            store='baraah-kids',
            facts=dict(
                product_id='P1', product_name='تراك شتوي أطفال', product_type='tracksuits',
                sizes='من 2 إلى 8 سنوات', colors='وردي، أزرق', price='12000',
                offer='قطعتين ب20 الف', image_url='https://catalog.test/p1.jpg',
            ),
            fee=5000,
        )
        self.entry.responses.policy_loader = lambda _: {'delivery_fee': {'بغداد': 5000}}
        res, parts = self.send('عندي عمر 4 وعمر 7')
        self.assertEqual('continue', res['action'], res)
        reply = self.text(parts)
        self.assertIn('4 سنوات', reply)
        self.assertIn('7 سنوات', reply)
        self.assertIn('20 ألف', reply)
        self.assertIn('25 ألف', reply)  # 20k two-piece offer + 5k delivery via pricing.py!

    def test_product_without_two_piece_offer_does_not_pitch_second_item(self):
        self.replay(
            store='baraah-kids',
            facts=dict(
                product_id='P1', product_name='فستان سادة', product_type='dresses',
                sizes='من 2 إلى 8 سنوات', colors='وردي، أبيض', price='15000',
                offer='', image_url='https://catalog.test/p1.jpg',
            ),
            fee=5000,
        )
        self.assertIsNone(real_two_piece_offer(self.products[0]))
        self.entry.responses.writer = lambda ctx: [dict(type='text', text='متوفر وردي لعمر 5 سنوات، دزّيلي رقمج وعنوانج حتى أثبتلج الحجز؟')]
        res, parts = self.send('اريد وردي عمر 5 سنوات')
        self.assertEqual('continue', res['action'], res)
        self.assertFalse(any(p.get('second_item_offer') for p in parts), parts)
        self.assertNotIn('قطعتين', self.text(parts))


if __name__ == '__main__':
    unittest.main()
