"""After booking: «غير لون اكو» about the add-on paused the chat as an exchange, and «هدية لو ينحسب» got another
piece's price. Before it: «لا، قطعتين وحدة بنفسجية وحدة وردية» was read as one piece only."""
import unittest

from account_app.sales_runtime.second_item import insists_on_two, wants_other_colour
from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_yes_adds_the_piece import YesAddsThePiece as Scaffold

COAT = base.model('C1', 'كوت اسود سحاب', 'outerwear', 'girls', 'من 6 الى 12 سنة', 20000, colors='اسود')
TRACK = base.model('T1', 'تراك 3 قطع', 'sportswear', 'children', 'من 6 الى 14 سنة', 16000, colors='رصاصي، اسود')
ADDRESS = 'بغداد شارع تجريبي قرب محل تجريبي 07700000001'


class AddOnQuestionsAfterBooking(unittest.TestCase):
    for _name in ('setUp', 'tearDown', 'replay', 'send', 'text', 'talk', 'order_count'):
        locals()[_name] = getattr(Scaffold, _name)

    def after_booking(self, *texts):
        self.talk([COAT, TRACK], [('', 'IMG:C1'), ('عمر 12 سنة', 'إي متوفر قياس 12 سنة')])
        self.entry.responses.reviewer = None
        self.assertEqual('booked', self.send(ADDRESS, ad=False)[0]['action'])
        for text in texts:
            result, parts = self.send(text, ad=False)
        return result, self.text(parts)

    def test_another_colour_is_about_the_add_on(self):
        for texts in (('غير لون اكو',), ('اكو بناتي', 'غير لون اكو'), ('اكو بناتي', 'اكو غير لون؟')):
            with self.subTest(texts):
                result, said = self.after_booking(*texts)
                self.assertEqual('continue', result['action'], result)
                self.assertIn('تراك', said)
                self.assertIn('رصاصي', said)
                self.assertEqual(1, self.order_count())
                self.tearDown()
                self.setUp()

    def test_a_received_piece_in_another_colour_is_still_an_exchange(self):
        for text in ('جاني غير لون', 'الي وصلني غير لون'):
            with self.subTest(text):
                result, _ = self.after_booking(text)
                self.assertEqual('human', result['action'], result)
                self.tearDown()
                self.setUp()
        self.assertFalse(wants_other_colour('جاني غير لون'))

    def test_is_it_a_gift_gets_the_add_on_price(self):
        _, said = self.after_booking('شنو هذا هدية وياها لو ينحسب ويا المجموع؟')
        self.assertIn('16 ألف', said)
        self.assertIn('41 ألف', said)
        self.assertEqual(1, self.order_count())


class TwoPiecesAreNotOne(unittest.TestCase):
    for _name in ('setUp', 'tearDown', 'replay', 'start', 'send', 'text'):
        locals()[_name] = getattr(base.ConversationTests, _name)

    def test_half_the_order_is_never_booked(self):
        for reply, booked in (('لا حبي قطعتين وحده عمر 10 وحده عمر 8', 0), ('لا بس وحده', 1)):
            with self.subTest(reply):
                self.start()
                self.entry.media = lambda *_: dict(status='matched', product_ids=['J1'], latest_match='J1', product_id='J1')
                self.send('هاي بيش', ad=False, kind='image', refs=['a'])
                self.send('قطعه عمر 10سنة\nقطعه عمر 8سنة', ad=False)
                self.decide.return_value = dict(intent='buy', changes=[dict(values=dict(
                    product_id='J1', size='8 سنوات', color='أسود', quantity=1))])
                before = self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0]
                asked = ''
                for text in ('بغداد شارع تجريبي قرب محل تجريبي', '07700000001', 'نعم'):
                    asked += self.text(self.send(text, ad=False)[1])
                    if 'القطعتين:' in asked:
                        break
                self.assertIn('القطعتين:', asked)
                self.send(reply, ad=False)
                self.assertEqual(before + booked, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])
                self.tearDown()
                self.setUp()

    def test_wording(self):
        for text in ('لا حبي قطعتين وحده بنفسجيه وحده ورديه اي', 'لا اثنين', 'لا القطعتين', 'لا وحده ورديه ووحده بنفسجيه'):
            self.assertTrue(insists_on_two(text), text)
        for text in ('لا وحده', 'لا بس وحده', 'لا ما اريد قطعتين', 'ماريد قطعتين', 'لا بس عمر 8', 'لا'):
            self.assertFalse(insists_on_two(text), text)


if __name__ == '__main__':
    unittest.main()
