"""«سنه 11شهر» was asked for the age again after every answer."""
import unittest

from account_app import product_variants
from account_app.tests import test_dec22_live_conversations as base
from account_app.tests.test_dec31_yes_adds_the_piece import YesAddsThePiece as Scaffold


class YearAndMonths(unittest.TestCase):
    for _name in ('setUp', 'tearDown', 'replay', 'send', 'text', 'talk'):
        locals()[_name] = getattr(Scaffold, _name)

    def test_the_age_is_read_whole(self):
        for text, months in (('سنه 11شهر', 23), ('يلبس سنه 11شهر', 23), ('سنه 11 شهر', 23), ('سنتين 3 شهر', 27),
                             ('3 سنوات 6 شهور', 42), ('سنة و11 شهر', 23), ('اريد قياس ٤ سين', 48), ('سنه 3', 36)):
            self.assertEqual([months], [round(age * 12) for age in product_variants.child_ages(text)], text)
        self.assertEqual([3, 5], product_variants.child_ages('سنه 3، سنه 5'))

    def test_a_child_who_has_just_turned_three(self):
        for text in ('توه كمل ال3', 'ي هو عمره\nسنين\nتوه كمل ال3\nيوم عيد ميلاده', 'اريد عمر كمل التلث سنين', 'كمل ال3 سنين',
                     'تلاث سنوات'):
            self.assertEqual([3], product_variants.child_ages(text), text)
        for text in ('كمل ال3 قطع', 'كمل ال30', 'كمل 3', 'ثلث المبلغ'):
            self.assertEqual([], product_variants.child_ages(text), text)

    def test_the_age_stays_known_for_the_next_reply(self):
        dress = base.model('D', 'فستان كاروهات', 'dresses', 'girls', '1، 2، 3', 12000, colors='اسود', size_system='legacy')
        self.talk([dress], [('', 'IMG:D'), ('سنه 11شهر', 'إي عيوني، يرهم لعمرها.'), ('نوعيه شنو', 'قماشها تركي شتوي')])
        # The reply asks for the age only while no age is known.
        self.assertEqual([23], self.entry.responses._known_ages(self.scope))


if __name__ == '__main__':
    unittest.main()
