"""Bracketed ages, a district called «الانوار البيضاء», and the page's ready policy question. Synthetic text only."""
import unittest

from account_app import product_variants
from account_app.sales_runtime import intent
from account_app.tests import test_dec22_live_conversations as base


class SmallMisreadings(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk

    COAT = dict(base.model('C1', 'كوت نيلي', 'outerwear', 'girls', 'من 6 الى 12 سنة', 20000), colors='نيلي')

    def test_an_age_in_brackets(self):
        self.assertEqual([9], product_variants.child_ages('متوفر لعمر (٩) سنه'))
        self.assertEqual([9, 8], product_variants.child_ages('الكوت لعمر (٩) سنه والكاروهات لعمر (٨)'))
        self.assertEqual([1], product_variants.child_ages('عمر سنه'))

    def test_a_district_is_not_a_colour(self):
        self.assertEqual([], product_variants.colors('الكوت الانوار البيضاء'))
        self.assertEqual(['أبيض'], product_variants.colors('اريد القمصلة البيضاء'))
        sent = self.talk([self.COAT], [('', 'IMG:C1'), ('اكو عمر 7 سنوات اي ثبتي', 'إي متوفر'),
                                       ('الكوت الانوار البيضاء\n07700000000', 'تمام')])
        self.assertNotIn('أبيض', self.text(sent[-1][1]))

    def test_the_ready_policy_question_is_answered(self):
        for text in ('ما هي سياسة الاستبدال والاسترجاع لديكم؟', 'ما هي سياسة الاسترجاع'):
            self.assertTrue(intent.prepurchase_exchange_question(text), text)
        for text in ('اريد استبدال', 'وصلتني غلط شنو سياسة الاستبدال'):
            self.assertFalse(intent.prepurchase_exchange_question(text), text)
        sent = self.talk([self.COAT], [('', 'IMG:C1'), ('ما هي سياسة الاستبدال والاسترجاع لديكم', 'تفحصينه كدام المندوب')])
        self.assertEqual('continue', sent[-1][0]['action'])
        self.assertTrue(self.text(sent[-1][1]))

    def test_two_thousand_is_said_once(self):
        sent = self.talk([self.COAT], [('', 'IMG:C1'), ('شكد خصم', 'نزلتلج خصم ألفين ألف')])
        self.assertNotIn('ألفين ألف', self.text(sent[-1][1]))


if __name__ == '__main__':
    unittest.main()
