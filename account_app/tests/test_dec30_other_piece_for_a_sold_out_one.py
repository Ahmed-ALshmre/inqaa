"""One piece of a saved order ran out; the customer wants to see others for that child. Synthetic text only."""
import unittest
from unittest.mock import patch

from account_app.tests import test_dec22_live_conversations as base


class SoldOutPiece(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk

    def begin(self):
        track = lambda pid, name, ages: base.model(pid, name, 'tracksuits', 'girls', ages, 12000, colors='احمر', size_system='legacy')
        self.talk([dict(track('T1', 'تراك بيبي', 'من 1 الى 3 سنوات'), ad_ids=['ad-audit']),
                   track('T2', 'تراك طباقات', 'من 1 الى 6 سنة'), track('T3', 'تراك كبار', 'من 6 الى 14 سنة')], [])
        self.entry.responses.writer = lambda _c: [dict(type='text', text='تدللين.')]
        self.decide.return_value = dict(intent='buy', changes=[dict(values=dict(
            product_id='T1', size='1 سنوات', size_system='legacy'))], contact={}, answer=dict(facts=[], question_field=None))
        self.send('اريد عمر سنة')
        self.decide.return_value = dict(intent='continue')
        self.send('ثبتي', ad=False)
        self.send('07700000000 بغداد الكرادة', ad=False)
        self.assertEqual(1, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])

    def after(self, said, answer):
        self.begin()
        offer = [dict(type='image', url='https://catalog.test/T1.jpg', product_id='T1'), dict(type='text', text=said)]
        # What the model decided on the real chat: a change to a saved order.
        self.decide.return_value = dict(intent='buy', changes=[dict(new_line=True, values=dict(product_id='T2', quantity=1))])
        with patch.object(self.entry.responses, '_last_reply', lambda _s: offer):
            return self.send(answer, ad=False)

    def test_yes_please_shows_pieces_for_that_child(self):
        result, parts = self.after('هذا هو تراك بيبي. بس ما متوفر لعمر سنة، تحبين أشوفلج غيره؟ 🌷', 'ياريت')
        self.assertEqual('continue', result['action'])
        self.assertEqual(['T2'], [p['product_id'] for p in parts if p['type'] == 'image'])
        self.assertIn('طباقات', self.text(parts))

    def test_a_change_without_that_offer_still_goes_to_staff(self):
        result, _ = self.after('طلبج المسجل تراك بيبي.', 'ياريت')
        self.assertNotIn('booked-others', str(result))
        self.assertFalse([1 for (key,) in self.db.execute('SELECT reply_key FROM sales_v2_outbox') if key.startswith('booked-others')])


if __name__ == '__main__':
    unittest.main()
