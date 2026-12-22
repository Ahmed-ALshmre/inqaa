"""Task 4 acceptance tests: child size index, mandatory alternatives, and catalog gaps tool (Dec 22 spec)."""
import json
import tempfile
import unittest
from pathlib import Path

from account_app import child_size_index
from account_app.sales_runtime.copy_guard import validate_no_bare_oos
from account_app.tests import test_sales_runtime_handoff_replay as replay_fixtures
from tools import catalog_gaps_report


class ChildSizeIndexUnitTests(unittest.TestCase):
    def test_parse_age_range_ten_formats_including_arabic_indic(self):
        cases = [
            ('من 2 الى 7 سنوات', (24, 84)),
            ('من ٢ إلى ٧ سنوات', (24, 84)),
            ('2-7 سنة', (24, 84)),
            ('سنة ونص', (18, 18)),
            ('18 شهر', (18, 18)),
            ('١٨ شهر', (18, 18)),
            ('13 إلى 17 سنة', (156, 204)),
            ('١٣-١٧ سنة', (156, 204)),
            ('من 6 اشهر الى سنتين', (6, 24)),
            ('سنتين ونص', (30, 30)),
            ('80-110 سم', (9, 48)),
            ('120 سم', (60, 72)),
        ]
        for raw, expected in cases:
            with self.subTest(raw=raw):
                self.assertEqual(expected, child_size_index.parse_age_range(raw))

    def test_available_for_age_excludes_zero_quantity_warehouse_variants(self):
        product = {
            'product_id': 'P10',
            'product_name': 'تراك أطفال',
            'status': 'active',
            'stock': 'متوفر',
            'sizes': 'من 2 إلى 6 سنوات',
            'variant_stock': [
                {'color': 'أحمر', 'size': '120', 'quantity': 0},
                {'color': 'أزرق', 'size': '120', 'quantity': 4},
                {'color': 'أسود', 'size': '100', 'quantity': 0},
            ],
        }
        # Age 5 years = 60 months -> matches 120 cm (60-72m), only blue has qty > 0
        hits = child_size_index.available_for_age(product, 60)
        self.assertEqual([{'color': 'أزرق', 'size': '120', 'quantity': 4}], hits)
        # Age 2.5 years = 30 months -> matches 100 cm which has qty=0 -> empty
        self.assertEqual([], child_size_index.available_for_age(product, 30))

    def test_copy_guard_rejects_bare_oos_and_accepts_alternative_or_followup(self):
        with self.assertRaises(ValueError):
            validate_no_bare_oos([dict(type='text', text='هاللون مخلص حالياً.')])
        with self.assertRaises(ValueError):
            validate_no_bare_oos([dict(type='text', text='مو ضمن قياساته.')])
        # Acceptable with follow-up question or alternative or attached photo
        validate_no_bare_oos([dict(type='text', text='هاللون مخلص حالياً، تحبين أشوفلج لون ثاني؟')])
        validate_no_bare_oos([dict(type='text', text='هالموديل مخلص بس عدنا بديل متوفر لعمر 5 سنوات.')])
        validate_no_bare_oos([dict(type='image', url='https://catalog.test/a.jpg'), dict(type='text', text='هالموديل مخلص.')])

    def test_catalog_gaps_report_analyzes_and_writes_outputs(self):
        sample = [
            dict(product_id='P01', product_name='تراك', sizes='من 2 إلى 7 سنوات',
                 related_product_ids=['P02'], variant_stock=[{'color': 'أزرق', 'size': '120', 'quantity': 3}],
                 offer='قطعتين ب25 ألف الكمية محدودة'),
            dict(product_id='P02', product_name='قمصلة', sizes='فري سايز',
                 related_product_ids=[], offer='قطعتين ب30 ألف'),
        ]
        rows = catalog_gaps_report.analyze_products(sample)
        self.assertEqual(2, len(rows))
        self.assertTrue(rows[0]['age_range_parseable'])
        self.assertTrue(rows[0]['has_related_alternatives'])
        self.assertTrue(rows[0]['has_warehouse_link'])
        self.assertTrue(rows[0]['offer_has_scarcity'])
        self.assertFalse(rows[1]['age_range_parseable'])
        self.assertFalse(rows[1]['has_related_alternatives'])
        self.assertFalse(rows[1]['has_warehouse_link'])
        self.assertFalse(rows[1]['offer_has_scarcity'])
        with tempfile.TemporaryDirectory() as tmp:
            jpath, mpath = catalog_gaps_report.write_report('baraah-kids', rows, out_dir=Path(tmp))
            self.assertTrue(jpath.is_file())
            self.assertTrue(mpath.is_file())
            self.assertEqual(2, json.loads(jpath.read_text(encoding='utf-8'))['count'])


class MandatoryAlternativesEntrypointTests(unittest.TestCase):
    setUp = replay_fixtures.HandoffReplayTests.setUp
    tearDown = replay_fixtures.HandoffReplayTests.tearDown
    replay = replay_fixtures.HandoffReplayTests.replay
    send = replay_fixtures.HandoffReplayTests.send
    text = replay_fixtures.HandoffReplayTests.text

    def _setup_kids_catalog(self):
        self.replay(
            store='baraah-kids',
            facts=dict(
                product_id='P1', product_name='قمصلة كبيرة', product_type='outerwear',
                audience='boys', sizes='من 9 إلى 14 سنة', colors='أسود، كحلي',
                price='18000', stock='متوفر', image_url='https://catalog.test/p1.jpg',
                ad_ids=['ad-audit'],
            ),
        )
        self.products = [
            self.products[0],
            dict(product_id='P2', store_id='baraah-kids', product_name='قمصلة صغار أزرق',
                 product_type='outerwear', audience='boys', sizes='من 4 إلى 8 سنوات',
                 colors='أزرق، أخضر', price='17000', stock='متوفر', status='active',
                 image_url='https://catalog.test/p2.jpg', ad_ids=[]),
            dict(product_id='P3', store_id='baraah-kids', product_name='قمصلة شتوية بني',
                 product_type='outerwear', audience='boys', sizes='من 3 إلى 7 سنوات',
                 colors='بني، أخضر', price='16000', stock='متوفر', status='active',
                 image_url='https://catalog.test/p3.jpg', ad_ids=[]),
            # Zero-quantity warehouse product MUST NEVER appear in alternatives!
            dict(product_id='P_ZERO', store_id='baraah-kids', product_name='قمصلة مخلصة بالمخزن',
                 product_type='outerwear', audience='boys', sizes='من 4 إلى 8 سنوات',
                 colors='أخضر، أسود', price='17500', stock='متوفر', status='active',
                 variant_stock=[{'color': 'أخضر', 'size': '120', 'quantity': 0}],
                 image_url='https://catalog.test/pzero.jpg', ad_ids=[]),
        ]

    def test_oos_color_offers_available_colors_and_in_stock_alternatives_with_photos(self):
        self._setup_kids_catalog()
        result, parts = self.send('اريد لون أخضر')
        self.assertEqual('continue', result['action'], result)
        img_ids = [p.get('product_id') for p in parts if p.get('type') == 'image']
        self.assertGreaterEqual(len(img_ids), 2, parts)
        self.assertNotIn('P_ZERO', img_ids)
        reply = self.text(parts)
        self.assertTrue('أسود' in reply or 'قمصلة صغار' in reply, reply)
        self.assertNotIn('مخلصة بالمخزن', reply)

    def test_age_outside_model_range_returns_in_stock_alternatives_for_age_6(self):
        self._setup_kids_catalog()
        result, parts = self.send('متوفر لعمر 6 سنوات؟')
        self.assertEqual('continue', result['action'], result)
        img_ids = [p.get('product_id') for p in parts if p.get('type') == 'image']
        self.assertEqual(2, len(img_ids), parts)
        self.assertIn('P2', img_ids)
        self.assertIn('P3', img_ids)
        self.assertNotIn('P_ZERO', img_ids)
        reply = self.text(parts)
        self.assertIn('بدائل', reply)

    def test_zero_alternatives_gives_honest_reply_with_followup_no_fabrication(self):
        self._setup_kids_catalog()
        # Ask for age 6 months (6m) when all catalog items are 3-14 years
        result, parts = self.send('عندكم لعمر 6 اشهر؟')
        self.assertEqual('continue', result['action'], result)
        reply = self.text(parts)
        self.assertIn('؟', reply)
        self.assertIn('أقرب عمر', reply)
        self.assertNotIn('مخلصة بالمخزن', reply)
        self.assertEqual([], [p for p in parts if p.get('type') == 'image'])

    def test_general_age_query_returns_top_available_items_with_photos(self):
        self._setup_kids_catalog()
        result, parts = self.send('شنو عندكم لعمر 6 سنوات ولادي؟', ad=False)
        self.assertEqual('continue', result['action'], result)
        img_ids = [p.get('product_id') for p in parts if p.get('type') == 'image']
        self.assertGreaterEqual(len(img_ids), 2, parts)
        self.assertNotIn('P_ZERO', img_ids)


if __name__ == '__main__':
    unittest.main()
