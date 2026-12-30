"""Owner rule: a piece refused with the courier present costs nothing, delivery included. Synthetic text only."""
import unittest

from account_app.sales_runtime.intent import prepurchase_return_question
from account_app.tests import test_dec22_live_conversations as base


class FreeReturn(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk

    def ask(self, question, said):
        self.talk([dict(base.model('J1', 'قمصلة فرو', 'outerwear', 'children', 'من 7 الى 10 سنوات', 17000, colors='اسود',
                                   size_system='legacy'), ad_ids=['ad-audit'])], [])
        self.entry.responses.writer = lambda _c: [dict(type='text', text=said)]
        self.decide.return_value = dict(intent='continue')
        self.send('السعر')
        return self.text(self.send(question)[1])

    def test_the_answer_is_the_free_return(self):
        reply = self.ask('اي بس من يجي حتى إذا ارجعها يآخذ التوصيل لازم', 'تدللين.')
        self.assertIn('بدون ما تدفعين ولا دينار حتى أجور التوصيل', reply)

    def test_the_writer_cannot_charge_delivery_for_a_return(self):
        for said in ('الفحص كدام المندوب وإذا ما عجبتج ترجع وما تدفعين غير أجور التوصيل 5 آلاف فقط.',
                     'إذا ما ناسبتج ترجعيها وما تدفعين إلا التوصيل.'):
            self.tearDown()
            self.setUp()
            reply = self.ask('شلون الدفع', said)
            self.assertNotRegex(reply, 'تدفعين (?:غير|إلا)')

    def test_which_messages_ask_it(self):
        for text in ('اذا رجعتها ادفع توصيل؟', 'يعني اذا ما اعجبتني ورجعتها انطي توصيل', 'ادفع التوصيل حتى اذا ارجعها'):
            self.assertTrue(prepurchase_return_question(text), text)
        for text in ('شكد ياخذ توصيل', 'ادفع التوصيل للمندوب؟', 'اذا رجعت للبيت ادز العنوان', 'وصلتني وارجعها ادفع توصيل'):
            self.assertFalse(prepurchase_return_question(text), text)


if __name__ == '__main__':
    unittest.main()
