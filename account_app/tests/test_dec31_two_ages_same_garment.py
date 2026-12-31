"""Two ages asked about the pictured jacket are answered with jackets, not with a dress. Synthetic text only."""
import unittest

from account_app.tests import test_dec22_live_conversations as base


class TwoAgesSameGarment(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk

    def ask(self, *extra):
        self.talk([dict(base.model('J1', 'قمصلة كاروهات', 'outerwear', 'children', 'من 4 الى 12 سنة', 12000, colors='احمر',
                                   size_system='legacy'), ad_ids=['ad-audit']),
                   dict(base.model('D1', 'فستان كروهات', 'dresses', 'girls', 'من 2 الى 6 سنوات', 12000, colors='اسود',
                                   size_system='legacy'), ad_ids=[]), *extra], [])
        self.entry.responses.writer = lambda _c: [dict(type='text', text='تدللين.')]
        self.decide.return_value = dict(intent='continue')
        self.send('السعر')
        return self.text(self.send('قياس ٣ سنه و٨ سنه متوفر ؟؟')[1])

    def test_a_dress_does_not_stand_in_for_the_jacket(self):
        reply = self.ask()
        self.assertNotIn('فستان', reply)
        self.assertIn('مخلص حالياً لعمر 3 سنوات', reply)
        self.assertIn('لعمر 8 سنوات: قمصلة كاروهات', reply)

    def test_another_jacket_that_fits_is_offered(self):
        reply = self.ask(dict(base.model('J2', 'قمصلة بيبي', 'outerwear', 'children', 'من 1 الى 4 سنوات', 10000,
                                         colors='اخضر', size_system='legacy'), ad_ids=[]))
        self.assertIn('قطعة لعمر 3 سنوات (قمصلة بيبي) وقطعة لعمر 8 سنوات (قمصلة كاروهات)', reply)


if __name__ == '__main__':
    unittest.main()
