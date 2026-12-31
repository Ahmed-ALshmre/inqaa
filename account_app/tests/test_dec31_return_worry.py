"""«If it is small does it go back?» is a buyer's worry, not a return. Synthetic text only."""
import unittest

from account_app.sales_runtime.intent import exchange_or_return_request, prepurchase_exchange_question, prepurchase_return_question
from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_after_booking_replies import AfterBooking


class ReturnWorry(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    start = base.ConversationTests.start
    seed = base.ConversationTests.seed
    focus_on = base.ConversationTests.focus_on
    book = AfterBooking.book

    def pending(self):
        return [row[0] for row in self.db.execute("SELECT reason FROM human_reviews WHERE status='pending'")]

    def test_the_worry_is_answered_and_the_sale_goes_on(self):
        for worry in ('تمام اذا ماعجني القماش ارجعه', 'ان شاءالله\nاذا صغير ترجع\nلوتتبدل\nاني بغداد الدورة قرب مكتبة الامل',
                      'اذا صغير ترجع', 'اذا طلع كبير عليه تبدلونه؟', 'واذا مخالف للنشر مرجع وبدون توصيل'):
            with self.subTest(worry):
                self.tearDown()
                self.setUp()
                self.start()
                self.focus_on('J1')
                self.send('عمر 6 سنوات', ad=False)
                result, parts = self.send(worry, ad=False)
                self.assertRegex(self.text(parts), 'المندوب', result)
                self.assertEqual('active', self.entry.store.snapshot(self.scope)['data']['control_mode'])
                self.assertFalse([r for r in self.pending() if 'exchange' in r])

    def test_the_address_beside_the_worry_is_kept(self):
        self.start()
        self.focus_on('J1')
        self.send('عمر 6 سنوات', ad=False)
        self.send('اذا صغير ترجع\nلوتتبدل\nاني بغداد الدورة قرب مكتبة الامل', ad=False)
        self.assertEqual('booked', self.send('07700000001', ad=False)[0]['action'])

    def test_the_add_on_colour_with_a_condition_is_an_answer(self):
        self.book()
        self.send('اي عمر 7 سنوات', ad=False)
        _, parts = self.send('رصاصي\nواذا مخالف للنشر مرجع وبدون توصيل', ad=False)
        self.assertIn('رصاصي', self.text(parts))
        self.assertFalse([r for r in self.pending() if 'exchange' in r])

    def test_a_received_piece_still_goes_to_staff(self):
        for text in ('وصلتني صغيرة اريد ابدلها', 'طلعت صغيرة ارجعها', 'اجاني لون مخالف', 'اريد ارجع القطعة'):
            self.assertFalse(prepurchase_return_question(text) or prepurchase_exchange_question(text), text)
            self.assertTrue(exchange_or_return_request(text, has_order=True), text)


if __name__ == '__main__':
    unittest.main()
