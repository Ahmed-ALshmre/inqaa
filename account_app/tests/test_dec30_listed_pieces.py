"""The customer lists two garments with their sizes; half of that is never booked in silence. Synthetic text only."""
import unittest

from account_app.sales_runtime import light_turns, second_item
from account_app.tests import test_dec22_live_conversations as base


class ListedPieces(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk
    order_count = base.ConversationTests.order_count

    GREEN = base.model('G1', 'قمصلة z', 'outerwear', 'children', 'من 4 الى 9 سنة', 18000, colors='اخضر')
    PURPLE = base.model('B1', 'قمصلة بنفسجي', 'outerwear', 'girls', 'من 5 الى 10 سنة', 18000, colors='بنفسجي')
    ADDRESS = 'ميسان حي النور شارع المدرسة 07700000000'

    def test_reading_a_list(self):
        for text in ('خوش قمصلة صبياني قياس ٩ وقمصلة بناتي بنفسجي قياس ١٠', 'كوت نيلي عمر 11\nقمصلة عمر 8'):
            self.assertEqual(2, len(second_item.listed_pieces(text)), text)
        for text in ('قمصلة قياس 9 لو كوت قياس 9', 'اكو قمصلة قياس 9 وكوت قياس 10؟', 'قمصلة خضراء قياس 9',
                     'اريد قمصلة وكوت'):
            self.assertEqual([], second_item.listed_pieces(text), text)

    def test_two_listed_pieces_are_not_booked_as_one(self):
        sent = self.talk([self.GREEN, self.PURPLE], [
            ('', 'IMG:G1'), ('عمر 9 سنوات', 'متوفر'), ('اي اريدها', 'تدلل'),
            ('خوش قمصلة صبياني قياس ٩ وقمصلة بناتي بنفسجي قياس ١٠', 'متوفرات الاثنين'), (self.ADDRESS, 'تمام')])
        self.assertEqual(0, self.order_count())
        self.assertIn('القطعتين', self.text(sent[-1][1]))

    def test_one_piece_after_the_list_still_books(self):
        sent = self.talk([self.GREEN, self.PURPLE], [
            ('', 'IMG:G1'), ('عمر 9 سنوات', 'متوفر'), ('اي اريدها', 'تدلل'), (self.ADDRESS, 'تمام')])
        self.assertEqual('booked', sent[-1][0]['action'])

    def test_a_yes_to_seeing_models_never_asks_for_the_address(self):
        for offer in ('متوفر، تحب تشوف موديل بناتي لعمر 10؟', 'القمصلة لحد 9 سنوات. تحب أشوفلك نوع أو عمر ثاني؟'):
            self.assertTrue(light_turns.offers_viewing(offer), offer)
            self.tearDown()
            self.setUp()
            sent = self.talk([self.GREEN, self.PURPLE], [('', 'IMG:G1'), ('عمر 9 سنوات', offer), ('اي', 'تفضل هاي الموديلات')])
            self.assertNotIn('رقم الموبايل', self.text(sent[-1][1]))
        self.assertFalse(light_turns.offers_viewing('تحبين تشوفين صورة النيلي لو نثبت الأسود؟'))
        self.assertFalse(light_turns.offers_viewing('أثبتلج الحجز؟'))


if __name__ == '__main__':
    unittest.main()
