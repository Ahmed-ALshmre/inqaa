"""Al-Qadisiyah is a quarter in many cities; beside another town it is not Al-Diwaniyah. Synthetic text only."""
import unittest

from account_app.checkout import contact_fields
from account_app.sales_runtime.negotiation import destination


class QadisiyahQuarter(unittest.TestCase):
    def test_the_town_decides_the_province(self):
        for text, province in (('المحمودية مجمع القادسية', 'بغداد'), ('سامراء القادسية', 'صلاح الدين'),
                               ('الفلوجة حي القادسية', 'الأنبار'), ('كركوك القادسية قرب المدرسة', 'كركوك')):
            self.assertEqual(province, contact_fields(text).get('province'), text)
            self.assertNotEqual('الديوانية', destination(text), text)

    def test_a_quarter_alone_names_no_province(self):
        self.assertIsNone(contact_fields('مجمع القادسية عمارة 4').get('province'))

    def test_a_building_number_is_not_maysan(self):
        self.assertEqual('بغداد', contact_fields('بسماية عمارة 12 شقة 5').get('province'))
        self.assertEqual('ميسان', contact_fields('عمارة حي الحسين').get('province'))
        self.assertEqual('ميسان', contact_fields('العمارة 14 تموز').get('province'))

    def test_the_province_keeps_its_other_name(self):
        for text in ('القادسية عفك', 'محافظة القادسية الشامية', 'الديوانية حي القادسية', 'القادسية قرب السوق'):
            self.assertEqual('الديوانية', contact_fields(text).get('province'), text)


if __name__ == '__main__':
    unittest.main()
