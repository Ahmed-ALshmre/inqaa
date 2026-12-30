"""A reminder never says an age or colour «بعدها متوفرة» that the product card does not have."""
import unittest
from unittest.mock import patch

from account_app import app as m

CARD = dict(product_id='P1', store_id='nasmat-tifl', product_name='قمصلة تجريبية', price='15000', stock='متوفر',
            status='active', sizes='من 9 الى 14 سنة', colors='بيجي وردي', size_system='legacy')


class FollowupTruth(unittest.TestCase):
    def reminder(self, months, colors=()):
        facts = dict(children=[dict(age_months=months)], colors=list(colors))
        with patch.object(m, 'load_active_products', return_value=[CARD]), \
                patch.object(m.variant_inventory, 'with_stock', side_effect=lambda _db, _store, rows: rows):
            return m._build_smart_followup_message(None, 'nasmat-tifl', 'x', CARD, dict(known_facts=facts, last_open_point='confirm'))

    def test_an_age_we_refused_gets_no_reminder(self):
        self.assertIsNone(self.reminder(96))

    def test_a_colour_that_does_not_exist_is_not_promised(self):
        said = self.reminder(144, ['بيج', 'أسود'])
        self.assertIn('متوفرة', said)
        self.assertNotIn('أسود', said)

    def test_real_choices_are_still_named(self):
        said = self.reminder(144, ['وردي'])
        self.assertIn('وردي', said)
        self.assertIn('12', said)


if __name__ == '__main__':
    unittest.main()
