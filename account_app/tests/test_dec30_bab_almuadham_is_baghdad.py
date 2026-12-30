"""A Baghdad district sent beside the number is the address; the black coat named later is not Kut. Synthetic text."""
import unittest

from account_app.sales_runtime.contact import declarations


class BabAlMuadham(unittest.TestCase):
    def test_district_beside_the_number_is_the_address(self):
        got = declarations('مع التوصيل شكد يصيرن\nباب المعظم الفضل 07700000000\nتمام', {})
        self.assertEqual(('بغداد', 'باب المعظم الفضل', '07700000000'), (got.get('province'), got.get('address'), got.get('phone')))

    def test_the_black_coat_does_not_replace_it(self):
        before = dict(province='بغداد', address='باب المعظم الفضل', phone='07700000000')
        for text in ('وكوت الاسود', 'الكوت الأسود\nوالقمصان البيج\nبناتي عمر 8سنوات'):
            self.assertEqual({}, declarations(text, before))

    def test_asking_the_fee_is_not_an_address(self):
        self.assertFalse(declarations('شكد واصل لبغداد باب المعظم', {}).get('address'))


if __name__ == '__main__':
    unittest.main()
