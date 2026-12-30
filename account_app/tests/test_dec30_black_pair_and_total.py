"""Two children «اثنينهم لون اسود», and «تمام» to the total that includes the add-on. Synthetic text only."""
import unittest

from account_app.sales_runtime import second_item
from account_app.tests import test_dec22_live_conversations as base


class BlackPairAndTotal(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk

    NAVY = base.model('N1', 'كوت نيلي', 'outerwear', 'girls', 'من 6 الى 12 سنة', 20000, colors='نيلي')
    BLACK = base.model('K1', 'كوت اسود سحاب', 'outerwear', 'girls', 'من 6 الى 12 سنة', 20000, colors='اسود')
    SUIT = base.model('S1', 'طقم رباط', 'sets', 'boys', 'من 1 الى 6 سنة', 17000, colors='رصاصي نيلي')
    RED = base.model('R1', 'قمصلة كاروهات', 'outerwear', 'children', 'من 4 الى 12 سنة', 12000, colors='احمر')
    PAIR = 'اريد قطعتين\nواحد عمر ٩ سنوات\nوالثاني عمر ١٢ سنه\nاثنينهم لون '

    def test_both_in_the_colour_they_asked(self):
        for colour, name in (('اسود', 'كوت اسود سحاب'), ('نيلي', 'كوت نيلي')):
            self.tearDown()
            self.setUp()
            reply = self.text(self.talk([self.NAVY, self.BLACK], [('', 'IMG:N1'), (self.PAIR + colour, 'متوفر')])[-1][1])
            self.assertEqual(2, reply.count(name), reply)
            self.assertIn('40 ألف', reply)

    def test_yes_to_the_total_with_the_add_on(self):
        booked = [('', 'IMG:S1'), ('عمره اربع سنوات', 'متوفر'), ('اريد الرصاصي', 'تمام'),
                  ('ديالى بعقوبة حي المصطفى 07700000000', 'تمام'), ('شكد التوصيل', '5 آلاف')]
        for said, adds in (('القمصلة بـ12 ألف ويا الطقم والتوصيل يصير المجموع الكلي 34 ألف.', True),
                           ('سعر الطقم 17 ألف والتوصيل 5 آلاف، المجموع الكلي 22 ألف.', False)):
            self.tearDown()
            self.setUp()
            sent = self.talk([self.SUIT, self.RED], [*booked, ('والجاكيت؟', said), ('تمام', 'نورتينا')])
            self.assertEqual(adds, 'نطلب إضافة' in self.text(sent[-1][1]), self.text(sent[-1][1]))

    def test_amount_is_read_whole(self):
        order, offer = dict(total=22000), dict(price_iqd=12000)
        self.assertTrue(second_item.quotes_order_with('المجموع 34 ألف', order, offer))
        self.assertFalse(second_item.quotes_order_with('المجموع 134 ألف', order, offer))
        self.assertFalse(second_item.quotes_order_with('المجموع 34 ألف', None, offer))


if __name__ == '__main__':
    unittest.main()
