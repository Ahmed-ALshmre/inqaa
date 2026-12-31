"""«تحبين أضيفه للطلب؟» «نعم» adds that piece. Synthetic text only."""
import unittest

from account_app.sales_runtime import light_turns
from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_after_booking_replies import AfterBooking


class YesAddsThePiece(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk
    start = base.ConversationTests.start
    seed = base.ConversationTests.seed
    focus_on = base.ConversationTests.focus_on
    order_count = base.ConversationTests.order_count
    book = AfterBooking.book

    COAT = base.model('Z1', 'قمصلة z', 'outerwear', 'children', 'من 4 الى 9 سنة', 18000, colors='اخضر')
    TRACK = base.model('T1', 'تراك الابطال', 'tracksuits', 'boys', 'من 1 الى 6 سنة', 15000, colors='ابيض (اوف وايت كريمي ) نيلي')
    OTHER = base.model('T2', 'تراك بيبي', 'tracksuits', 'children', 'من 1 الى 3 سنة', 12000, colors='رصاصي')

    def lines_after(self, offer, reply):
        self.tearDown()
        self.setUp()
        self.talk([self.COAT, self.TRACK, self.OTHER], [
            ('', 'IMG:Z1'), ('عمر 4 سنوات', 'متوفر، تحبين أثبتلج؟'),
            ('اي ثبتي\nبغداد شارع الشيخ عمر قرب جامع الشافعي', 'تمام'),
            ('والثانيه عمر سنتين ونص', 'القمصلة مخلصة لهالعمر، يا موديل عجبج؟')])
        self.entry.responses.reviewer = lambda *_: dict(verdict='wrong', reply=offer)
        self.send('حلو', ad=False)
        self.entry.responses.reviewer = None
        self.send(reply, ad=False)
        return [(line['product_id'], line.get('size'), line.get('color'))
                for line in self.entry.store.snapshot(self.scope)['data']['cart']]

    OFFER = ['سعر تراك الأبطال الكريمي 15 ألف عيوني 🌷', 'تحبين أضيفه للطلب لعمر سنتين ونص؟']

    def test_yes_adds_it_and_both_are_booked(self):
        lines = self.lines_after(self.OFFER, 'نعم')
        self.assertEqual({'Z1', 'T1'}, {line[0] for line in lines})
        self.assertEqual('كريمي', next(line[2] for line in lines if line[0] == 'T1'))
        self.assertEqual('booked', self.send('07700000001', ad=False)[0]['action'])
        self.assertEqual(33000, self.db.execute('SELECT product_total FROM orders').fetchone()[0])

    def test_nothing_is_added_without_a_clear_yes_to_one_piece(self):
        for offer, reply in ((self.OFFER, 'لا'), (['سعر تراك الأبطال 15 ألف', 'تحبين أضيفه للطلب لعمر سنتين ونص؟'], 'نعم'),
                             (['تراك الأبطال الكريمي وتراك بيبي متوفرات', 'تحبين أضيفه للطلب لعمر سنتين ونص؟'], 'نعم')):
            self.assertNotIn('T1', [line[0] for line in self.lines_after(offer, reply)], offer)

    def test_when_does_it_arrive_after_booking_is_not_a_late_order(self):
        self.book()
        result, _ = self.send('تمام شوكت يوصل\nالطلب', ad=False)
        self.assertEqual('order_eta', result['action'])
        self.assertEqual('active', self.entry.store.snapshot(self.scope)['data']['control_mode'])
        self.assertNotEqual('order_eta', self.send('تأخر الطلب شوكت يوصل', ad=False)[0].get('action'))

    def test_yes_with_no_known_piece_does_not_ask_for_the_address(self):
        last = dict(text='يا قطعة تقصدين حتى أگولج سعرها؟', question_field='product')
        for state, field in (({}, 'product'), (dict(focus_product_id='Z1'), 'contact.details')):
            part = light_turns.build_light_reply('ack', state, None, last_reply=last)[0]
            self.assertEqual(field, part['question_field'])


if __name__ == '__main__':
    unittest.main()
