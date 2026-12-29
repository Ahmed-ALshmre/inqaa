"""Synthetic replays: a third child dropped, a photo album never summed, a refused second piece offered again."""
import json
import unittest

from account_app import product_variants
from account_app.sales_runtime.response import ALBUM_TOTAL, Responses
from account_app.sales_runtime.second_item import declined_second_item
from account_app.tests import test_dec22_live_conversations as base
from account_app.tests import test_sales_runtime_linking as linking


class ChildAges(unittest.TestCase):
    def test_every_child_is_read(self):
        for text, ages in (('عندي عمر 7 وعندي عمر 9 وعندي 11', [7, 9, 11]), ('عمر 7 و 9 و 11', [7, 9, 11]),
                           ('يلبس.ثالث.سنوات', [3]), ('عندي عمر 5 وعندي 11 الف', [5]), ('عمر 6 و 2 قطعة', [6]),
                           ('البنت سنتين والثالث ثلاث سنوات', [2, 3])):
            self.assertEqual(ages, product_variants.child_ages(text), text)


class Family(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    start = base.ConversationTests.start
    focus_on = base.ConversationTests.focus_on

    def test_three_children_are_quoted_and_booked_as_three_pieces(self):
        self.start()
        self.products[:] = [dict(base.CATALOG[3], sizes='من 4 الى 12 سنة', colors='اسود')]
        self.focus_on('J1')
        self.entry.responses.writer = lambda _: [dict(type='text', text='تدللين عيوني.')]
        _, parts = self.send('عندي عمر 7 وعندي عمر 9 وعندي 11', ad=False)
        text = self.text(parts)
        for wanted in ('7 سنوات', '9 سنوات', '11 سنة', 'الـ3 قطع', '54 ألف'):
            self.assertIn(wanted, text)
        self.send('اي', ad=False)
        self.send('بغداد الكرادة قرب الساحة 07801234567', ad=False)
        cart = self.entry.store.snapshot(self.scope)['data']['cart']
        self.assertEqual(3, sum(int(line.get('quantity') or 1) for line in cart), cart)
        self.assertEqual(1, self.db.execute('SELECT COUNT(*) FROM orders').fetchone()[0])


class AlbumTotal(unittest.TestCase):
    setUp = linking.LinkingTests.setUp
    tearDown = linking.LinkingTests.tearDown
    event = linking.LinkingTests.event
    version = linking.LinkingTests.version

    def closing(self, question):
        pids = [p['product_id'] for p in self.products[:2]]
        self.products[0].update(price=16000)
        self.products[1].update(price=20000)
        responses = Responses(self.store, self.loader, lambda _: [dict(type='text', text='تدللين')],
                              policy_loader=lambda _: dict(delivery_fee=dict(بغداد=5000, البصرة=5000)),
                              product_photos=lambda p, c, **_: [dict(type='image', url='https://example.test/x.jpg',
                                                                     product_id=p['product_id'], color='')])
        return responses.ask_about_photo(
            self.scope, self.event(question), self.version(), self.loader('khuyoot'), question,
            [dict(actor='customer', text=question)], [], dict(omit_welcome=False, omit_return_salam=False),
            'product-detail', multiple=True, matched_product_ids=pids)[-1]['text']

    def test_the_sum_is_given_when_it_is_asked(self):
        for question in ('هذني شكد حسابهن', 'ممكن مجموع الحساب', 'هذني شكد يصيرن الحساب'):
            self.assertIn('36 ألف', self.closing(question))
        self.assertIn('41 ألف', self.closing('ممكن مجموع الحساب'))

    def test_prices_alone_are_not_summed(self):
        self.assertNotIn('مجموع', self.closing('شكد سعرهن؟'))
        self.assertIsNone(ALBUM_TOTAL.search('شكد سعر التراك'))


class SecondPiece(unittest.TestCase):
    def test_one_piece_closes_the_offer(self):
        for text in ('قطعة واحدة', 'لا قطعة واحدة', 'حبيبتي أريد قطعة وحدة'):
            self.assertTrue(declined_second_item(text), text)
        for text in ('قطعة واحدة شكد سعرها', 'اريد قطعتين', 'قطعة واحدة لكل طفل'):
            self.assertFalse(declined_second_item(text), text)


if __name__ == '__main__':
    unittest.main()
