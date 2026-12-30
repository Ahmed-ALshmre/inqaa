"""Turns that ended in «ثواني» and a staff review although the answer was already known. Synthetic text only."""
import unittest
from types import SimpleNamespace
from unittest.mock import Mock

from account_app import catalog_profile, sales_answers
from account_app.sales_runtime import recovery
from account_app.sales_runtime.contracts import DecisionRejected
from account_app.sales_runtime.response import Responses
from account_app.tests import test_dec22_live_conversations as base


class NeedlessHandoffs(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk

    COAT = base.model('K1', 'كوت نيلي', 'outerwear', 'children', 'من 6 الى 12 سنة', 20000, colors='نيلي')

    def refused(self, text):
        self.decide.side_effect = DecisionRejected('decision_invalid')
        self.entry.runtime.backup = Mock(advise=Mock(side_effect=DecisionRejected('bad_advice')))
        self.entry.responses.writer = lambda _c: [dict(type='text', text='تدللين')]
        return self.send(text, ad=False)

    def test_book_it_needs_no_model(self):
        for text in ('اثبت', 'تمام', 'اي اريده'):
            self.tearDown()
            self.setUp()
            self.talk([self.COAT], [('', 'IMG:K1'), ('عمر 8 سنوات', 'متوفر، دزيلي العنوان ورقم الموبايل')])
            outcome, _ = self.refused(text)
            self.assertEqual('continue', outcome['action'], (text, outcome))

    def test_a_second_childs_age_never_replaces_the_first(self):
        cart = [dict(product_id='K1', age_months=132)]
        plan = dict(changes=[dict(values=dict(product_id='K1', age_months=96))])
        self.assertTrue(recovery.moves_known_age(dict(state=dict(cart=cart)), plan))
        self.assertFalse(recovery.moves_known_age(dict(state=dict(cart=[dict(product_id='K1')])), plan))
        self.assertFalse(recovery.moves_known_age(dict(state=dict(cart=cart)), dict(changes=[])))

    def test_absent_garment_and_video_are_answered_plainly(self):
        catalog = SimpleNamespace(products={'K1': dict(self.COAT)})
        state = dict(cart=[], focus_product_id='K1', contact={})
        say = lambda text, **st: Responses._plain_no(dict(mode='continue', customer_gender='female'), catalog, dict(state, **st), text)
        self.assertIn('ما متوفر عدنا', say('وبناطير ماعدكم')['text'])
        self.assertIn('رقم الموبايل', say('وبناطير ماعدكم')['text'])
        self.assertIn('صور الموديل', say('اريد اشوفه بفيديو')['text'])
        for text in ('كوت ثاني', 'ليش غالي', 'اريد ارجع البنطرون', 'رفضت البناطير'):
            self.assertIsNone(say(text), text)
        self.assertIsNone(say('وبناطير ماعدكم', order_id=1))

    def test_plain_words_are_read(self):
        self.assertEqual(['trousers'], catalog_profile.query_types('بناطير'))
        self.assertNotIn('season', recovery.requested_fields('شنوقماشتو'))
        self.assertIn('season', recovery.requested_fields('هو شتوي'))


if __name__ == '__main__':
    unittest.main()
