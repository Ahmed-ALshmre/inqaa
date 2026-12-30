"""We told the customer the order is four pieces; one of them is never booked in silence. Synthetic text only."""
import unittest

from account_app.tests import test_dec22_live_conversations as base


class StatedCount(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk
    order_count = base.ConversationTests.order_count

    PLAID = base.model('G1', 'قمصلة كاروهات', 'outerwear', 'children', 'من 4 الى 12 سنة', 12000, colors='احمر')
    TRACK = base.model('T1', 'تراك 3 قطع', 'outerwear', 'children', 'من 4 الى 12 سنة', 16000, colors='اسود')
    ADDRESS = 'ميسان حي النور شارع المدرسة 07700000000'

    def order(self, model, said, *more):
        self.tearDown()
        self.setUp()
        return self.talk([model], [('', f'IMG:{model["product_id"]}'), ('عمر 8 سنوات', 'متوفر'),
                                   ('اي اريدها', said), *more, (self.ADDRESS, 'تمام')])[-1]

    def test_fewer_than_we_said_goes_to_staff(self):
        for said in ('صار طلبك 4 قطع لعمر 8 سنوات. بس دزلي العنوان', 'يصير المجموع 4 قطع، نثبت الطلب كامل؟'):
            outcome, _ = self.order(self.PLAID, said)
            self.assertNotEqual('booked', outcome.get('action'), said)
            self.assertEqual(0, self.order_count())

    def test_the_rest_still_books(self):
        for model, said, more in (
                (self.PLAID, 'تدلل، دزلي العنوان', ()),
                (self.TRACK, 'صار طلبك 3 قطع، دزلي العنوان', ()),
                (self.PLAID, 'صار طلبك 4 قطع، دزلي العنوان', (('لا بس وحدة', 'صار قطعة وحدة، دزلي العنوان'),))):
            outcome, _ = self.order(model, said, *more)
            self.assertEqual('booked', outcome.get('action'), (said, more))


if __name__ == '__main__':
    unittest.main()
