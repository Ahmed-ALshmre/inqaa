"""Whether a jacket comes with the dress is on the card or it is staff's to say. Synthetic text only."""
import unittest

from account_app.sales_runtime.facts import requested_fields
from account_app.tests import test_dec22_live_conversations as base


class WhatComesWithIt(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk

    def ask(self, question, **card):
        self.talk([dict(base.model('D1', 'فستان كروهات', 'dresses', 'girls', 'من 2 الى 6 سنوات', 12000, colors='اسود',
                                   size_system='legacy'), ad_ids=['ad-audit'], **card)], [])
        self.entry.responses.writer = lambda _c: [dict(type='text', text='لا الفستان يجي قطعة وحدة بدون جاكيت.')]
        self.decide.return_value = dict(intent='continue')
        self.send('السعر')
        return self.text(self.send(question)[1])

    def test_an_unrecorded_extra_piece_is_never_denied(self):
        reply = self.ask('الفستان وياه ترواكه مو')
        self.assertNotIn('بدون', reply)
        self.assertIn('أتأكد', reply)
        self.assertEqual([('composition',)], [tuple(r) for r in self.db.execute('SELECT topic FROM product_questions')])

    def test_a_recorded_extra_piece_needs_no_staff(self):
        self.ask('فستان وياه جاكيت', bundle_contents='فستان مع جاكيت فرو')
        self.assertEqual(0, self.db.execute('SELECT COUNT(*) FROM product_questions').fetchone()[0])

    def test_wanting_another_piece_is_not_this_question(self):
        for text in ('اريد وياه جاكيت', 'ثبتي وياه قمصلة', 'شكد سعر الجاكيت وياه', 'دزيلي وياه بنطرون', 'وياها قمصلة ولادي عمر سنتين'):
            self.assertNotIn('composition', requested_fields(text), text)
        for text in ('هاي مو ترواكه وياه', 'الجاكيت وياها؟', 'فستان وياه جاكيت'):
            self.assertIn('composition', requested_fields(text), text)


if __name__ == '__main__':
    unittest.main()
