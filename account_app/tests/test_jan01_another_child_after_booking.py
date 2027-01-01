"""Booked for a child of five, then asked for a tracksuit for twelve: «ما متوفر لعمر 5 سنوات و12 سنوات»."""
import unittest

from account_app import sales_voice
from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_yes_adds_the_piece import YesAddsThePiece as Scaffold

SET = base.model('R1', 'طقم رباط', 'outfit', 'children', 'من 2 الى 8 سنة', 17000, colors='رصاصي', size_system='legacy')
TRACK = base.model('T1', 'تراك 3 قطع', 'sportswear', 'boys', 'من 6 الى 14 سنة', 16000, colors='اسود', size_system='legacy')


class AnotherChildAfterBooking(unittest.TestCase):
    for _name in ('setUp', 'tearDown', 'replay', 'send', 'text', 'talk', 'order_count'):
        locals()[_name] = getattr(Scaffold, _name)

    def booked(self):
        self.talk([SET, TRACK], [('', 'IMG:R1'), ('عمر 5 سنوات', 'إي متوفر قياس 5 سنوات')])
        self.entry.responses.reviewer = lambda *_: dict(verdict='wrong', reply=['أثبتلج طقم رباط هسه؟'])
        self.send('بغداد شارع تجريبي قرب محل تجريبي 07700000001', ad=False)
        self.send('ثبت', ad=False)
        self.assertEqual(1, self.order_count())

    def test_only_the_new_age_counts(self):
        self.booked()
        self.assertEqual([60], self.entry.responses._known_ages(self.scope))
        self.send('اكو تراكات عمر ١٢ ولادي', ad=False)
        self.assertEqual([144], self.entry.responses._known_ages(self.scope))
        _, outbox = self.send('بلا اشوف صورته', ad=False)
        self.assertNotIn('5 سنوات و', self.text(outbox))
        self.assertEqual([144], self.entry.responses._known_ages(self.scope))

    def test_two_children_named_together_both_count(self):
        self.booked()
        self.send('اريد تراك لعمر 7 سنوات ولعمر 9 سنوات', ad=False)
        self.assertEqual([84, 108], sorted(self.entry.responses._known_ages(self.scope)))

    def test_a_removed_welcome_leaves_nothing_behind(self):
        for text, wanted in (('هلا بك أخي، التوصيل 5 آلاف', 'أخي، التوصيل 5 آلاف'), ('هلا بيك التوصيل 5 آلاف', 'التوصيل 5 آلاف'),
                             ('أهلاً بكم، التوصيل 5 آلاف', 'التوصيل 5 آلاف')):
            self.assertEqual(wanted, sales_voice.trim_opening_greetings(text, omit_welcome=True, omit_return_salam=False))


if __name__ == '__main__':
    unittest.main()
