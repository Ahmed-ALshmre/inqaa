import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import requests
import account_app.app as app_module
from account_app import menger, variant_inventory, warehouse_sync


VALID_WAREHOUSE_KEY = 'w' * 40


def _resp(status=200, payload=None):
    return Mock(
        status_code=status,
        json=Mock(return_value=payload if payload is not None else {}),
    )


class WarehouseClientAndOverlayTests(unittest.TestCase):
    def setUp(self):
        warehouse_sync.clear_cache()
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        menger.init_db(self.db)
        variant_inventory.init(self.db)
        warehouse_sync.init_db(self.db)
        self.db.commit()
        self.env = patch.dict('os.environ', {
            'MENGER_ORDERS_API_URL': 'https://orders.example/api/v1/orders',
            'MENGER_ORDERS_API_KEY': 'orders-only-key-' + ('x' * 30),
            'MENGER_WAREHOUSE_READ_API_KEY': '',
            'MENGER_BASE_URL': '',
        })
        self.env.start()
        self.addCleanup(self.env.stop)
        self.addCleanup(self.db.close)
        self.addCleanup(warehouse_sync.clear_cache)

    def test_never_falls_back_to_orders_api_key(self):
        cfg = warehouse_sync.config(self.db, public=True)
        self.assertFalse(cfg['configured'])
        self.assertFalse(cfg['key_configured'])
        with self.assertRaises(warehouse_sync.WarehouseSyncError) as ctx:
            warehouse_sync.fetch_items(self.db)
        self.assertEqual(ctx.exception.code, 'not_configured')

    def test_pagination_deduplication_clamping_and_no_redirects(self):
        menger.save_connection(self.db, {
            'api_url': 'https://menger.example/api/v1/orders',
            'source': 'lamsa-project',
            'warehouse_api_key': VALID_WAREHOUSE_KEY,
        })
        page1 = _resp(200, {
            'ok': True,
            'items': [
                {
                    'id': 'item-1', 'name': 'فستان ملكي', 'sku': 'SKU-1', 'unit': 'قطعة',
                    'quantity': 5, 'minimum_quantity': 2, 'is_low': False,
                    'location': 'رف A', 'unallocated_quantity': 0,
                    'updated_at': '2026-12-07T09:15:00Z',
                    'variants': [
                        {'id': 'v1', 'color': 'أسود', 'size': '44', 'quantity': 3},
                        {'id': 'v2', 'color': 'وردي', 'size': '46', 'quantity': -2},
                    ],
                    'linked_products': [{'product_id': 'rp-1', 'product_name': 'فستان', 'store_id': 'st-1', 'store_name': 'لمسة'}],
                },
            ],
            'pagination': {'limit': 1, 'offset': 0, 'next_offset': 1},
        })
        page2 = _resp(200, {
            'ok': True,
            'items': [
                {'id': 'item-1', 'name': 'duplicate', 'quantity': 99, 'variants': []},
                {'id': 'item-2', 'name': 'تراك ولادي', 'sku': 'SKU-2', 'quantity': -4, 'variants': []},
            ],
            'pagination': {'limit': 1, 'offset': 1, 'next_offset': None},
        })
        with patch.object(warehouse_sync.requests, 'get', side_effect=[page1, page2]) as get_mock:
            items = warehouse_sync.fetch_items(self.db, store_id='st-1', query='فستان', limit=1)
        self.assertEqual(get_mock.call_count, 2)
        for call in get_mock.call_args_list:
            self.assertEqual(call.args[0], 'https://menger.example/api/v1/warehouse')
            self.assertIs(call.kwargs['allow_redirects'], False)
            self.assertEqual(call.kwargs['headers']['Authorization'], 'Bearer ' + VALID_WAREHOUSE_KEY)
            self.assertEqual(call.kwargs['headers']['Cache-Control'], 'no-store')
        self.assertEqual([i['id'] for i in items], ['item-1', 'item-2'])
        self.assertEqual(items[0]['quantity'], 5)
        self.assertEqual(items[0]['variants'][1]['quantity'], 0)
        self.assertEqual(items[1]['quantity'], 0)

    def test_error_codes_and_redirect_blocking_never_leak_key(self):
        menger.save_connection(self.db, {
            'source': 'lamsa-project',
            'warehouse_base_url': 'https://menger.example',
            'warehouse_api_key': VALID_WAREHOUSE_KEY,
        })
        cases = [
            (_resp(302), 'redirect_blocked'),
            (_resp(401, {'ok': False, 'error': 'unauthorized'}), 'unauthorized'),
            (_resp(404, {'ok': False, 'error': 'store_not_found'}), 'store_not_found'),
            (_resp(503, {'ok': False, 'error': 'integration_not_configured'}), 'integration_not_configured'),
            (_resp(503, {'ok': False, 'error': 'database_unavailable'}), 'database_unavailable'),
        ]
        for mock_resp, expected_code in cases:
            with self.subTest(code=expected_code):
                with patch.object(warehouse_sync.requests, 'get', return_value=mock_resp):
                    with self.assertRaises(warehouse_sync.WarehouseSyncError) as ctx:
                        warehouse_sync.fetch_items(self.db)
                self.assertEqual(ctx.exception.code, expected_code)
                self.assertNotIn(VALID_WAREHOUSE_KEY, str(ctx.exception))

    def test_toggle_on_and_off_runtime_overlay_and_read_only_allocate(self):
        menger.save_connection(self.db, {
            'source': 'lamsa-project',
            'warehouse_base_url': 'https://menger.example',
            'warehouse_api_key': VALID_WAREHOUSE_KEY,
        })
        # Also seed local SQLite variant stock to prove warehouse overrides it and allocate NEVER deducts it.
        variant_inventory.replace(self.db, 'default', 'P001', [
            {'color': 'اسود', 'size': '44', 'quantity': 9},
        ])
        self.db.commit()

        product = {
            'product_id': 'P001',
            'store_id': 'default',
            'product_name': 'فستان ملكي',
            'status': 'active',
            'stock': 'متوفر',
            'colors': 'أسود، وردي',
            'sizes': '44، 46',
            'size_system': 'clothing',
        }
        api_payload = _resp(200, {
            'ok': True,
            'items': [{
                'id': 'wh-1', 'name': 'فستان ملكي', 'sku': 'M-01',
                'quantity': 2, 'is_low': True,
                'variants': [
                    {'id': 'v1', 'color': 'أسود', 'size': '44', 'quantity': 2},
                    {'id': 'v2', 'color': 'وردي', 'size': '46', 'quantity': 0},
                ],
                'linked_products': [],
            }],
            'pagination': {'limit': 100, 'offset': 0, 'next_offset': None},
        })
        with patch.object(warehouse_sync.requests, 'get', return_value=api_payload):
            link, sync = warehouse_sync.save_link(self.db, 'default', 'P001', {
                'enabled': True, 'warehouse_item_id': 'wh-1', 'warehouse_item_name': 'فستان ملكي',
            })
            self.assertTrue(link['enabled'])
            self.assertEqual(sync['synced'], 1)
            loaded = variant_inventory.with_stock(self.db, 'default', [product])[0]

        self.assertEqual(loaded['stock'], 'متوفر')
        self.assertEqual(loaded['stock_quantity'], '2')
        self.assertIn('limited_stock', loaded.get('sales_cues') or [])
        view = variant_inventory.sales_view(loaded)
        self.assertEqual(view['colors'], 'أسود')
        self.assertEqual(view['sizes'], '44')
        self.assertEqual(view['stock_quantity'], 2)

        # Trying to allocate an OOS variant raises StockError.
        with self.assertRaises(variant_inventory.StockError):
            variant_inventory.allocate(
                self.db, 501, 'default',
                [{'product_id': 'P001', 'color': 'وردي', 'size': '46', 'quantity': 1}],
                [loaded],
            )

        # Booking an in-stock warehouse variant succeeds WITHOUT decrementing local SQLite stock!
        variant_inventory.allocate(
            self.db, 502, 'default',
            [{'product_id': 'P001', 'color': 'أسود', 'size': '44', 'quantity': 2}],
            [loaded],
        )
        local_rows = variant_inventory.rows_by_product(self.db, 'default')['P001']
        self.assertEqual(local_rows[0]['quantity'], 9)

        # Disabling warehouse sync on this product restores local manual stock immediately.
        warehouse_sync.save_link(self.db, 'default', 'P001', {'enabled': False}, sync_now=False)
        reverted = variant_inventory.with_stock(self.db, 'default', [product])[0]
        self.assertNotIn('_warehouse_live', reverted)
        self.assertEqual(reverted['variant_stock'][0]['quantity'], 9)

    def test_size_only_variants_preserve_colors_and_stale_cache_survives_outage(self):
        menger.save_connection(self.db, {
            'source': 'lamsa-project',
            'warehouse_base_url': 'https://menger.example',
            'warehouse_api_key': VALID_WAREHOUSE_KEY,
        })
        product = {
            'product_id': 'P002', 'store_id': 'default', 'product_name': 'تراك',
            'status': 'active', 'stock': 'متوفر', 'colors': 'أزرق، رصاصي',
            'sizes': '38، 40', 'size_system': 'clothing',
        }
        api_payload = _resp(200, {
            'ok': True,
            'items': [{
                'id': 'wh-2', 'name': 'تراك', 'quantity': 3,
                'variants': [
                    {'id': 'v1', 'color': '', 'size': '38', 'quantity': 3},
                    {'id': 'v2', 'color': '', 'size': '40', 'quantity': 0},
                ],
                'linked_products': [],
            }],
            'pagination': {'limit': 100, 'offset': 0, 'next_offset': None},
        })
        with patch.object(warehouse_sync.requests, 'get', return_value=api_payload):
            warehouse_sync.save_link(self.db, 'default', 'P002', {
                'enabled': True, 'warehouse_item_id': 'wh-2', 'warehouse_item_name': 'تراك',
            })

        # Simulate Menger outage after cache expires — must fall back to cached DB snapshot, never crash!
        warehouse_sync.clear_cache()
        with patch.object(warehouse_sync.requests, 'get', side_effect=requests.Timeout('down')):
            loaded = variant_inventory.with_stock(self.db, 'default', [product])[0]
        view = variant_inventory.sales_view(loaded)
        self.assertEqual(view['colors'], 'أزرق، رصاصي')
        self.assertEqual(view['sizes'], '38')
        self.assertEqual(view['stock'], 'متوفر')

    def test_item_without_variants_uses_total_quantity_and_zero_marks_oos(self):
        menger.save_connection(self.db, {
            'source': 'lamsa-project',
            'warehouse_base_url': 'https://menger.example',
            'warehouse_api_key': VALID_WAREHOUSE_KEY,
        })
        product = {
            'product_id': 'P003', 'store_id': 'default', 'product_name': 'حقيبة',
            'status': 'active', 'stock': 'متوفر', 'colors': 'أسود', 'size_system': 'none',
        }
        api_payload = _resp(200, {
            'ok': True,
            'items': [{'id': 'wh-3', 'name': 'حقيبة', 'quantity': 0, 'variants': [], 'linked_products': []}],
            'pagination': {'limit': 100, 'offset': 0, 'next_offset': None},
        })
        with patch.object(warehouse_sync.requests, 'get', return_value=api_payload):
            warehouse_sync.save_link(self.db, 'default', 'P003', {
                'enabled': True, 'warehouse_item_id': 'wh-3', 'warehouse_item_name': 'حقيبة',
            })
            loaded = variant_inventory.with_stock(self.db, 'default', [product])[0]
        self.assertEqual(loaded['stock'], 'نفذ')
        self.assertEqual(loaded['stock_quantity'], '0')
        self.assertNotIn('variant_stock', loaded)

    def test_store_specific_size_systems_kids_chinese_khuyoot_eu_and_lamsa_xl(self):
        menger.save_connection(self.db, {
            'source': 'lamsa-project',
            'warehouse_base_url': 'https://menger.example',
            'warehouse_api_key': VALID_WAREHOUSE_KEY,
        })
        # 1) Baraah Kids: Chinese cm codes (80=1y, 90=2y, 100=3y, 140=7y) on legacy age product
        kids_product = {
            'product_id': 'K01', 'store_id': 'baraah-kids', 'product_name': 'تراك ولادي',
            'status': 'active', 'stock': 'متوفر', 'colors': 'أزرق',
            'sizes': 'من 1 الى 7 سنوات', 'size_system': 'legacy',
        }
        kids_payload = _resp(200, {
            'ok': True,
            'items': [{
                'id': 'wh-kids', 'name': 'تراك ولادي', 'quantity': 5,
                'variants': [
                    {'id': 'v1', 'color': 'أزرق', 'size': '80', 'quantity': 2},
                    {'id': 'v2', 'color': 'أزرق', 'size': '90', 'quantity': 0},
                    {'id': 'v3', 'color': 'أزرق', 'size': '100سم', 'quantity': 3},
                ],
                'linked_products': [],
            }],
            'pagination': {'limit': 100, 'offset': 0, 'next_offset': None},
        })
        with patch.object(warehouse_sync.requests, 'get', return_value=kids_payload):
            link, _ = warehouse_sync.save_link(self.db, 'baraah-kids', 'K01', {
                'enabled': True, 'warehouse_item_id': 'wh-kids', 'warehouse_item_name': 'تراك ولادي',
            })
            loaded_kids = variant_inventory.with_stock(self.db, 'baraah-kids', [kids_product])[0]
        self.assertEqual(len(variant_inventory.choices(loaded_kids, size='سنة')), 1)
        self.assertEqual(variant_inventory.choices(loaded_kids, size='سنة')[0]['quantity'], 2)
        self.assertEqual(variant_inventory.choices(loaded_kids, size='80')[0]['quantity'], 2)
        self.assertEqual(variant_inventory.choices(loaded_kids, size='سنتين'), [])
        self.assertEqual(variant_inventory.choices(loaded_kids, size='3 سنوات')[0]['quantity'], 3)
        self.assertEqual(variant_inventory.sales_view(loaded_kids)['sizes'], 'من 1 الى 7 سنوات')
        annotated = warehouse_sync.annotate_link_for_product(link, kids_product)
        self.assertEqual([v.get('mapped_size') for v in annotated['last_variants']], ['سنة', 'سنتين', '3 سنوات'])

        # 2) Khuyoot: EU numeric sizes (38, 40, قياس 42, ٤٤)
        warehouse_sync.clear_cache()
        khuyoot_product = {
            'product_id': 'KH01', 'store_id': 'khuyoot', 'product_name': 'كيلوت',
            'status': 'active', 'stock': 'متوفر', 'colors': 'أسود',
            'sizes': 'من 38 الى 52', 'size_system': 'legacy',
        }
        khuyoot_payload = _resp(200, {
            'ok': True,
            'items': [{
                'id': 'wh-kh', 'name': 'كيلوت', 'quantity': 4,
                'variants': [
                    {'id': 'v1', 'color': 'أسود', 'size': '38', 'quantity': 1},
                    {'id': 'v2', 'color': 'أسود', 'size': 'قياس 40', 'quantity': 3},
                    {'id': 'v3', 'color': 'أسود', 'size': '٤٢', 'quantity': 0},
                ],
                'linked_products': [],
            }],
            'pagination': {'limit': 100, 'offset': 0, 'next_offset': None},
        })
        with patch.object(warehouse_sync.requests, 'get', return_value=khuyoot_payload):
            warehouse_sync.save_link(self.db, 'khuyoot', 'KH01', {
                'enabled': True, 'warehouse_item_id': 'wh-kh', 'warehouse_item_name': 'كيلوت',
            })
            loaded_kh = variant_inventory.with_stock(self.db, 'khuyoot', [khuyoot_product])[0]
        self.assertEqual(variant_inventory.choices(loaded_kh, size='40')[0]['quantity'], 3)
        self.assertEqual(variant_inventory.choices(loaded_kh, size='42'), [])
        self.assertEqual(variant_inventory.sales_view(loaded_kh)['sizes'], '38، 40')

        # 3) Lamsa: Letter sizes (S, M, L, XL, 2XL/XXL) even when product card lists weight range!
        warehouse_sync.clear_cache()
        lamsa_product = {
            'product_id': 'LM01', 'store_id': 'default', 'product_name': 'سوت',
            'status': 'active', 'stock': 'متوفر', 'colors': 'بيج',
            'sizes': 'من 55 الى 90 كيلو', 'size_system': 'legacy',
        }
        lamsa_payload = _resp(200, {
            'ok': True,
            'items': [{
                'id': 'wh-lm', 'name': 'سوت', 'quantity': 6,
                'variants': [
                    {'id': 'v1', 'color': 'بيج', 'size': 'xl', 'quantity': 4},
                    {'id': 'v2', 'color': 'بيج', 'size': '2XL', 'quantity': 2},
                    {'id': 'v3', 'color': 'بيج', 'size': 'L', 'quantity': 0},
                ],
                'linked_products': [],
            }],
            'pagination': {'limit': 100, 'offset': 0, 'next_offset': None},
        })
        with patch.object(warehouse_sync.requests, 'get', return_value=lamsa_payload):
            warehouse_sync.save_link(self.db, 'default', 'LM01', {
                'enabled': True, 'warehouse_item_id': 'wh-lm', 'warehouse_item_name': 'سوت',
            })
            loaded_lm = variant_inventory.with_stock(self.db, 'default', [lamsa_product])[0]
        self.assertEqual(variant_inventory.choices(loaded_lm, size='XL')[0]['quantity'], 4)
        self.assertEqual(variant_inventory.choices(loaded_lm, size='اكس لارج')[0]['quantity'], 4)
        self.assertEqual(variant_inventory.choices(loaded_lm, size='دبل اكس')[0]['quantity'], 2)
        self.assertEqual(variant_inventory.choices(loaded_lm, size='L'), [])
        self.assertEqual(variant_inventory.sales_view(loaded_lm)['sizes'], 'XL، XXL')

    def test_compound_warehouse_color_auto_reconciles_and_supports_manual_override(self):
        # Exact live P021 ("بدلة احمر") scenario: warehouse calls cream "احمر + ابيض" while card has "احمر كريمي اسود"
        menger.save_connection(self.db, {
            'source': 'lamsa-project',
            'warehouse_base_url': 'https://menger.example',
            'warehouse_api_key': VALID_WAREHOUSE_KEY,
        })
        p021 = {
            'product_id': 'P021', 'store_id': 'baraah-kids', 'product_name': 'بدلة احمر',
            'status': 'active', 'stock': 'متوفر', 'colors': 'احمر كريمي اسود',
            'sizes': 'من 1 الى 3 سنة', 'size_system': 'legacy',
            'image_colors': {'https://img/1.jpg': 'كريمي', 'https://img/2.jpg': 'احمر', 'https://img/3.jpg': 'اسود'},
        }
        live_payload = _resp(200, {
            'ok': True,
            'items': [{
                'id': 'wh-p021', 'name': 'بدلة ابيض', 'sku': 'PRD-000002', 'quantity': 32,
                'variants': [
                    {'id': 'v1', 'color': 'احمر', 'size': '80', 'quantity': 7},
                    {'id': 'v2', 'color': 'احمر', 'size': '90', 'quantity': 1},
                    {'id': 'v3', 'color': 'احمر', 'size': '100', 'quantity': 1},
                    {'id': 'v4', 'color': 'احمر + ابيض', 'size': '80', 'quantity': 4},
                    {'id': 'v5', 'color': 'احمر + ابيض', 'size': '90', 'quantity': 3},
                    {'id': 'v6', 'color': 'احمر + ابيض', 'size': '100', 'quantity': 9},
                    {'id': 'v7', 'color': 'اسود', 'size': '80', 'quantity': 4},
                    {'id': 'v8', 'color': 'اسود', 'size': '90', 'quantity': 3},
                    {'id': 'v9', 'color': 'اسود', 'size': '100', 'quantity': 0},
                ],
                'linked_products': [],
            }],
            'pagination': {'limit': 100, 'offset': 0, 'next_offset': None},
        })
        with patch.object(warehouse_sync.requests, 'get', return_value=live_payload):
            link, _ = warehouse_sync.save_link(self.db, 'baraah-kids', 'P021', {
                'enabled': True, 'warehouse_item_id': 'wh-p021', 'warehouse_item_name': 'بدلة ابيض',
            })
            loaded = variant_inventory.with_stock(self.db, 'baraah-kids', [p021])[0]

        self.assertEqual(variant_inventory.choices(loaded, color='كريمي', size='سنة')[0]['quantity'], 4)
        self.assertEqual(variant_inventory.choices(loaded, color='كريمي', size='3 سنوات')[0]['quantity'], 9)
        self.assertEqual(variant_inventory.choices(loaded, color='أسود', size='3 سنوات'), [])
        self.assertEqual(variant_inventory.sales_view(loaded)['colors'], 'أحمر، أسود، كريمي')
        self.assertEqual(variant_inventory.sales_view(loaded)['stock_quantity'], 32)
        annotated = warehouse_sync.annotate_link_for_product(link, p021)
        by_wh = {r['warehouse_color']: r for r in annotated['resolved_color_map']}
        self.assertEqual(by_wh['احمر + ابيض']['mapped_color'], 'كريمي')
        self.assertEqual(by_wh['احمر + ابيض']['source'], 'auto')

        # Manual override via color_map takes precedence over auto mapping
        updated_link, _ = warehouse_sync.save_link(self.db, 'baraah-kids', 'P021', {
            'color_map': {'احمر + ابيض': 'أحمر'},
        }, sync_now=False)
        overridden = warehouse_sync.overlay_product(p021, updated_link)
        self.assertEqual(variant_inventory.choices(overridden, color='أحمر', size='سنة')[0]['quantity'], 11)
        self.assertEqual(variant_inventory.choices(overridden, color='كريمي', size='سنة'), [])

    def test_flexible_kids_age_bands_allow_natural_tolerance_and_block_oos_and_out_of_range(self):
        from account_app.sales_runtime.cart import Catalog
        p021 = {
            'product_id': 'P021', 'store_id': 'baraah-kids', 'product_name': 'بدلة احمر',
            'status': 'active', 'stock': 'متوفر', 'colors': 'احمر كريمي اسود',
            'sizes': 'من 1 الى 3 سنة', 'size_system': 'legacy',
        }
        link = {
            'enabled': True, 'warehouse_item_id': 'wh-p021', 'warehouse_item_name': 'بدلة ابيض',
            'warehouse_sku': 'PRD-000002', 'last_quantity': 32, 'last_is_low': False,
            'color_map': {},
            'last_variants': [
                {'id': 'v1', 'color': 'احمر', 'size': '80', 'quantity': 7},
                {'id': 'v2', 'color': 'احمر', 'size': '90', 'quantity': 1},
                {'id': 'v3', 'color': 'احمر', 'size': '100', 'quantity': 1},
                {'id': 'v4', 'color': 'احمر + ابيض', 'size': '80', 'quantity': 4},
                {'id': 'v5', 'color': 'احمر + ابيض', 'size': '90', 'quantity': 3},
                {'id': 'v6', 'color': 'احمر + ابيض', 'size': '100', 'quantity': 9},
                {'id': 'v7', 'color': 'اسود', 'size': '80', 'quantity': 4},
                {'id': 'v8', 'color': 'اسود', 'size': '90', 'quantity': 3},
                {'id': 'v9', 'color': 'اسود', 'size': '100', 'quantity': 0},
            ],
        }
        overlaid = warehouse_sync.overlay_product(p021, link)
        cat = Catalog('baraah-kids', [overlaid])

        # Flexible valid matches across 80 (9..16m), 90 (17..28m), 100 (29..40m)
        for color, age_txt, expected_qty in [
            ('أحمر', '9 أشهر', 7),
            ('كريمي', 'سنة و3 أشهر', 4),
            ('كريمي', 'سنة و4 أشهر', 4),
            ('أحمر', 'سنة ونص', 1),
            ('أسود', 'سنتين و3 أشهر', 3),
            ('كريمي', '3 سنوات و4 أشهر', 9),
        ]:
            with self.subTest(color=color, age=age_txt):
                rows = variant_inventory.choices(overlaid, color=color, size=age_txt)
                self.assertEqual(sum(r['quantity'] for r in rows), expected_qty)
                cat.validate({'product_id': 'P021', 'color': color, 'size': age_txt, 'size_system': 'legacy', 'quantity': 1})
                variant_inventory.allocate(self.db, 101, 'baraah-kids', [
                    {'product_id': 'P021', 'color': color, 'size': age_txt, 'quantity': 1},
                ], [overlaid])

        # Exceeding qty on flexible age raises StockError
        with self.assertRaises(variant_inventory.StockError):
            variant_inventory.allocate(self.db, 102, 'baraah-kids', [
                {'product_id': 'P021', 'color': 'أحمر', 'size': 'سنة ونص', 'quantity': 2},
            ], [overlaid])

        # OOS black at 100 (36m) still blocks 2.5 years (30m -> 36m)
        self.assertEqual(variant_inventory.choices(overlaid, color='أسود', size='سنتين ونص'), [])
        with self.assertRaises(variant_inventory.StockError):
            variant_inventory.allocate(self.db, 103, 'baraah-kids', [
                {'product_id': 'P021', 'color': 'أسود', 'size': 'سنتين ونص', 'quantity': 1},
            ], [overlaid])

        # Too small (6 months) or too big (4 years) remain rejected
        self.assertEqual(variant_inventory.choices(overlaid, color='أحمر', size='6 أشهر'), [])
        self.assertEqual(variant_inventory.choices(overlaid, color='كريمي', size='4 سنوات'), [])

    def test_warehouse_clearance_liquidation_upsell_and_1000_to_2000_addon_discount(self):
        from account_app import pricing, sales_intelligence
        from account_app.sales_runtime import hybrid_playbook, response as runtime_response
        from account_app.sales_runtime.cart import Catalog

        regular = {
            'product_id': 'P006', 'store_id': 'baraah-kids', 'product_name': 'فستان بناتي',
            'price': '15000', 'status': 'active', 'stock': 'متوفر', 'audience': 'girls',
            'product_type': 'dresses', 'colors': 'وردي', 'sizes': 'من 1 الى 5 سنوات', 'size_system': 'legacy',
        }
        wh_p021 = {
            'product_id': 'P021', 'store_id': 'baraah-kids', 'product_name': 'بدلة احمر',
            'price': '10000', 'status': 'active', 'stock': 'متوفر', 'audience': 'girls',
            'product_type': 'dresses', 'colors': 'أحمر، كريمي، أسود', 'sizes': 'من 1 الى 3 سنة',
            'size_system': 'legacy',
            '_warehouse_live': {'enabled': True, 'synced': True, 'item_id': 'wh-p021', 'quantity': 32},
            'variant_stock': [
                {'color': 'أحمر', 'size': '12 شهر', 'quantity': 7},
                {'color': 'أحمر', 'size': '24 شهر', 'quantity': 1},
                {'color': 'كريمي', 'size': '24 شهر', 'quantity': 3},
            ],
        }
        wh_p030 = {
            'product_id': 'P030', 'store_id': 'baraah-kids', 'product_name': 'تراك بناتي طباقات',
            'price': '15000', 'status': 'active', 'stock': 'متوفر', 'audience': 'girls',
            'product_type': 'tracksuits', 'colors': 'أحمر، كريمي، وردي', 'sizes': 'من 1 الى 5 سنوات',
            'size_system': 'legacy',
            '_warehouse_live': {'enabled': True, 'synced': True, 'item_id': 'wh-p030', 'quantity': 10},
            'variant_stock': [
                {'color': 'وردي', 'size': '24 شهر', 'quantity': 2},
                {'color': 'كريمي', 'size': '36 شهر', 'quantity': 0},
            ],
        }
        wh_boys = {
            'product_id': 'P016', 'store_id': 'baraah-kids', 'product_name': 'تراك ولادي تطعيم',
            'price': '15000', 'status': 'active', 'stock': 'متوفر', 'audience': 'boys',
            'product_type': 'tracksuits', 'colors': 'أخضر', 'sizes': 'من 2 الى 8 سنوات',
            'size_system': 'legacy',
            '_warehouse_live': {'enabled': True, 'synced': True, 'item_id': 'wh-p016', 'quantity': 5},
            'variant_stock': [{'color': 'أخضر', 'size': '24 شهر', 'quantity': 2}],
        }
        existing_disc_clear = {
            'product_id': 'P099', 'store_id': 'baraah-kids', 'product_name': 'فستان تصفية',
            'price': '16000', 'discount_iqd': 2000, 'clearance': True, 'status': 'active', 'stock': 'متوفر',
            'audience': 'girls', 'product_type': 'dresses', 'colors': 'وردي', 'sizes': 'من 1 الى 5 سنوات', 'size_system': 'legacy',
        }
        catalog_list = [regular, wh_p021, wh_p030, wh_boys, existing_disc_clear]

        # 1) Single standalone warehouse item -> NO add-on discount (full 10,000)
        q_single = pricing.quote([{'product_id': 'P021', 'quantity': 1}], catalog_list, 5000)
        self.assertEqual(q_single['product_total'], 10000)
        self.assertEqual(q_single['total_addon_discount_iqd'], 0)

        # 2) Regular (15,000) + added warehouse P021 (10,000) -> 1,000 IQD discount on P021 (total 24,000)
        q_reg_wh = pricing.quote([
            {'product_id': 'P006', 'quantity': 1},
            {'product_id': 'P021', 'quantity': 1},
        ], catalog_list, 5000)
        self.assertEqual(q_reg_wh['product_total'], 24000)
        self.assertEqual(q_reg_wh['total_addon_discount_iqd'], 1000)
        self.assertEqual(q_reg_wh['items'][1]['unit_price'], 9000)
        self.assertEqual(q_reg_wh['items'][1]['price_basis'], 'clearance_addon_discount')

        # 3) Warehouse P021 (10,000) + added warehouse P030 (15,000) -> 2,000 IQD discount on added P030 (total 23,000)
        q_wh_wh = pricing.quote([
            {'product_id': 'P021', 'quantity': 1},
            {'product_id': 'P030', 'quantity': 1},
        ], catalog_list, 5000)
        self.assertEqual(q_wh_wh['product_total'], 23000)
        self.assertEqual(q_wh_wh['total_addon_discount_iqd'], 2000)
        self.assertEqual(q_wh_wh['items'][0]['unit_price'], 10000)
        self.assertEqual(q_wh_wh['items'][1]['unit_price'], 13000)

        # 4) Pre-discounted clearance item (discount_iqd=2000) is NEVER double-discounted!
        q_no_double = pricing.quote([
            {'product_id': 'P006', 'quantity': 1},
            {'product_id': 'P099', 'quantity': 1},
        ], catalog_list, 5000)
        self.assertEqual(q_no_double['product_total'], 29000)  # 15000 + (16000 - 2000)
        self.assertEqual(q_no_double['total_addon_discount_iqd'], 0)

        # 5) Basket cross-sell pitches warehouse-linked girls P030 (age 2 available!), NEVER boys P016!
        cat = Catalog('baraah-kids', [regular, wh_p021, wh_p030, wh_boys])
        alts = hybrid_playbook.find_smart_alternatives(
            cat, wh_p021, 'احجزلي احمر عمر سنتين',
            state={'purchase_event': 'e1', 'cart': [{'product_id': 'P021', 'color': 'أحمر', 'size': 'سنتين', 'quantity': 1}]},
        )
        cross = alts.get('basket_cross_sell') or {}
        self.assertEqual(cross.get('product_id'), 'P030')
        self.assertTrue(cross.get('warehouse_clearance'))
        self.assertEqual(cross.get('addon_discount_iqd'), 2000)
        self.assertEqual(cross.get('available_colors'), ['وردي'])

        # 6) When age 3 is requested, P030 has 0 at 36m -> NOT pitched!
        alts_age3 = hybrid_playbook.find_smart_alternatives(
            cat, wh_p021, 'احجزلي احمر عمر 3 سنوات',
            state={'purchase_event': 'e1', 'cart': [{'product_id': 'P021', 'color': 'أحمر', 'size': '3 سنوات', 'quantity': 1}]},
        )
        self.assertNotEqual((alts_age3.get('basket_cross_sell') or {}).get('product_id'), 'P030')

        # 7) Clearance caption clearly shows exact 2,000 IQD discount and same delivery
        prof = sales_intelligence.profile(wh_p030)
        self.assertTrue(prof['clearance'])
        self.assertTrue(prof['warehouse_clearance'])
        self.assertEqual(prof['addon_discount_iqd'], 2000)
        cap = runtime_response.Responses.clearance_caption(dict(prof, matched_size='سنتين'), add_to_order=True)
        self.assertIn('خصم', cap['text'])
        self.assertIn('13', cap['text'])
        self.assertIn('نفس التوصيل', cap['text'])
        self.assertFalse(cap['text'].endswith('؟'))

    def test_deep_stress_copy_guard_raw_money_discount_cap_and_menger_invoice(self):
        from account_app import pricing, sales_intelligence, sales_recovery
        from account_app.sales_runtime import copy_guard, hybrid_playbook, negotiation, wording
        from account_app.sales_runtime.cart import Catalog

        regular = {
            'product_id': 'P006', 'store_id': 'baraah-kids', 'product_name': 'فستان بناتي',
            'price': '15000', 'status': 'active', 'stock': 'متوفر', 'audience': 'girls',
            'product_type': 'dresses', 'colors': 'وردي', 'sizes': 'من 1 الى 5 سنوات', 'size_system': 'legacy',
        }
        wh_p021 = {
            'product_id': 'P021', 'store_id': 'baraah-kids', 'product_name': 'بدلة احمر',
            'price': '10000', 'status': 'active', 'stock': 'متوفر', 'audience': 'girls',
            'product_type': 'dresses', 'colors': 'أحمر، كريمي', 'sizes': 'من 1 الى 3 سنة', 'size_system': 'legacy',
            '_warehouse_live': {'enabled': True, 'synced': True, 'item_id': 'wh-p021', 'quantity': 32},
            'variant_stock': [{'color': 'أحمر', 'size': '24 شهر', 'quantity': 2}],
        }
        wh_p030 = {
            'product_id': 'P030', 'store_id': 'baraah-kids', 'product_name': 'تراك بناتي طباقات',
            'price': '15000', 'status': 'active', 'stock': 'متوفر', 'audience': 'girls',
            'product_type': 'tracksuits', 'colors': 'وردي', 'sizes': 'من 1 الى 5 سنوات', 'size_system': 'legacy',
            'image_url': ['https://img/p030.jpg'],
            '_warehouse_live': {'enabled': True, 'synced': True, 'item_id': 'wh-p030', 'quantity': 10},
            'variant_stock': [{'color': 'وردي', 'size': '24 شهر', 'quantity': 2}],
        }
        cat = Catalog('baraah-kids', [regular, wh_p021, wh_p030])

        # 1) When amounts tokens are active, build_playbook MUST NOT leak RAW_MONEY words into basket_cross_sell or examples!
        pb_with_amounts = hybrid_playbook.build_playbook(
            'احجزلي احمر عمر سنتين',
            store_id='baraah-kids',
            state={'purchase_event': 'e1', 'cart': [{'product_id': 'P021', 'color': 'أحمر', 'size': 'سنتين', 'quantity': 1}]},
            product=wh_p021,
            catalog_stock='available',
            question='contact.phone',
            amounts={'subtotal': 10000, 'delivery_fee': 5000, 'total': 15000},
            catalog=cat,
        )
        cross = pb_with_amounts.get('basket_cross_sell') or {}
        self.assertTrue(cross.get('mention_discount_without_raw_numbers'))
        self.assertNotIn('addon_discount_text', cross)
        self.assertNotIn('addon_price_text', cross)
        for ex in pb_with_amounts.get('winning_examples') or []:
            self.assertIsNone(wording.RAW_MONEY.search(ex), f'RAW_MONEY leaked into example: {ex}')

        # 2) When addon photo is ALREADY attached (suppress_cross_sell=True), basket_cross_sell is suppressed (no double pitch!)
        pb_suppressed = hybrid_playbook.build_playbook(
            'احجزلي احمر عمر سنتين',
            store_id='baraah-kids',
            state={'purchase_event': 'e1', 'cart': [{'product_id': 'P021', 'color': 'أحمر', 'size': 'سنتين', 'quantity': 1}]},
            product=wh_p021,
            catalog_stock='available',
            question='contact.phone',
            amounts={'subtotal': 10000, 'delivery_fee': 5000, 'total': 15000},
            catalog=cat,
            suppress_cross_sell=True,
        )
        self.assertNotIn('basket_cross_sell', pb_suppressed or {})

        # 3) Copy guard + render_amounts PASS cleanly when replying about discounted multi-item cart!
        q2 = pricing.quote([
            {'line_id': 'L1', 'product_id': 'P021', 'color': 'أحمر', 'size': 'سنتين', 'quantity': 1},
            {'line_id': 'L2', 'product_id': 'P030', 'color': 'وردي', 'size': 'سنتين', 'quantity': 1},
        ], [wh_p021, wh_p030], 5000)
        q2['total'] = q2['product_total'] + q2['delivery_fee']
        self.assertEqual(q2['total'], 28000)
        self.assertEqual(q2['total_addon_discount_iqd'], 2000)
        parts = [{'type': 'text', 'text': 'تدللين عيوني، صار المجموع بعد الخصم {{total}} ويا التوصيل. دزيلي رقمج وعنوانج حتى أثبت الحجز؟'}]
        copy_guard.validate_copy(parts, 'contact.details', {'discount_allowed': bool(q2.get('total_addon_discount_iqd'))})
        rendered = wording.render_amounts(parts, {'total': 28000})
        self.assertIn('28', rendered[0]['text'])

        # 4) Negotiation cap NEVER stacks a second 2,000 IQD discount on top of a 2,000 IQD warehouse add-on discount!
        adj_2000 = negotiation.adjust({'price_request': {'amount': 2000, 'basis': 'discount'}}, q2)
        self.assertEqual(adj_2000['discount'], 0)
        self.assertEqual(adj_2000['product_total'], 23000)

        # And on a 1,000 IQD add-on discount (P006 15k + P021 10k -> 24k), negotiation allows AT MOST 1,000 more (total cap 2,000)!
        q1 = pricing.quote([
            {'line_id': 'L1', 'product_id': 'P006', 'color': 'وردي', 'size': 'سنتين', 'quantity': 1},
            {'line_id': 'L2', 'product_id': 'P021', 'color': 'أحمر', 'size': 'سنتين', 'quantity': 1},
        ], [regular, wh_p021], 5000)
        q1['total'] = q1['product_total'] + q1['delivery_fee']
        adj_1000 = negotiation.adjust({'price_request': {'amount': 2000, 'basis': 'discount'}}, q1)
        self.assertEqual(adj_1000['discount'], 1000)
        self.assertEqual(adj_1000['product_total'], 23000)

        # 5) Menger Orders API receives the EXACT discounted total (28,000 = 10,000 + 13,000 + 5,000 delivery)!
        order = {
            'store_id': 'baraah-kids', 'created_at': '2026-12-09T17:00:00+03:00',
            'phone': '07701234567', 'province': 'بغداد', 'address': 'الكرادة قرب ساحة كهرمانة',
            'product_total': q2['product_total'], 'delivery_fee': q2['delivery_fee'], 'total_amount': q2['total'],
            'items': [
                {'product_id': 'P021', 'product_name': 'بدلة احمر', 'color': 'أحمر', 'size': 'سنتين', 'quantity': 1, 'unit_price': 10000},
                {'product_id': 'P030', 'product_name': 'تراك بناتي طباقات', 'color': 'وردي', 'size': 'سنتين', 'quantity': 1, 'unit_price': 13000},
            ],
        }
        menger.enqueue(self.db, 777, order, [wh_p021, wh_p030])
        payload = json.loads(self.db.execute('SELECT payload FROM menger_deliveries WHERE order_id=777').fetchone()[0])
        self.assertEqual(payload['total_price'], 28000)
        self.assertEqual(payload['delivery_fee'], 5000)
        self.assertEqual(sum(i['quantity'] * i['unit_price'] for i in payload['items']), 23000)

        # 6) Customer accept vs decline wording on clearance_addon works cleanly
        self.assertEqual(sales_recovery.clearance_addon_answer('اي ضيفيه ويا الطلب'), 'add')
        self.assertEqual(sales_recovery.clearance_addon_answer('لا شكراً بس الأول'), 'keep')
        offer = {'product_id': 'P030', 'line_id': 'L1', 'size': 'سنتين', 'color': 'وردي', 'price_iqd': 15000, 'category': 'tracksuits'}
        state_one = {'cart': [{'line_id': 'L1', 'product_id': 'P021', 'color': 'أحمر', 'size': 'سنتين', 'quantity': 1}]}
        addon_vals = sales_intelligence.clearance_addon_values(cat, state_one, offer)
        self.assertEqual(addon_vals['product_id'], 'P030')
        self.assertEqual(addon_vals['color'], 'وردي')
        self.assertEqual(addon_vals['size'], 'سنتين')


class WarehouseDashboardApiTests(unittest.TestCase):
    def setUp(self):
        warehouse_sync.clear_cache()
        self.temp = tempfile.TemporaryDirectory()
        self.old_db = app_module.DB_PATH
        self.old_products = app_module.PRODUCTS_FILE
        app_module.DB_PATH = str(Path(self.temp.name) / 'test.db')
        products_path = Path(self.temp.name) / 'products.json'
        products_path.write_text(json.dumps([{
            'product_id': 'P101',
            'store_id': 'default',
            'product_name': 'فستان تجريبي',
            'price': '25000',
            'status': 'active',
            'stock': 'متوفر',
            'colors': 'أسود، بيج',
            'sizes': '42، 44',
            'size_system': 'clothing',
        }], ensure_ascii=False), encoding='utf-8')
        app_module.PRODUCTS_FILE = str(products_path)
        app_module.init_db()
        self.ctx = app_module.app.app_context()
        self.ctx.push()
        self.client = app_module.app.test_client()
        with self.client.session_transaction() as sess:
            sess['dashboard_authenticated'] = True
            sess['csrf_token'] = 'csrf-ok'
        self.headers = {'X-CSRF-Token': 'csrf-ok'}

    def tearDown(self):
        self.ctx.pop()
        app_module.DB_PATH = self.old_db
        app_module.PRODUCTS_FILE = self.old_products
        warehouse_sync.clear_cache()
        self.temp.cleanup()

    def test_settings_save_secret_stripping_in_backup_and_warehouse_test_route(self):
        bad = self.client.put('/api/settings/menger', json={
            'source': 'lamsa-project', 'warehouse_api_key': 'too-short',
        }, headers=self.headers)
        self.assertEqual(bad.status_code, 400)

        saved = self.client.put('/api/settings/menger', json={
            'source': 'lamsa-project',
            'warehouse_base_url': 'https://menger.example/api/v1/warehouse',
            'warehouse_api_key': VALID_WAREHOUSE_KEY,
        }, headers=self.headers)
        self.assertEqual(saved.status_code, 200, saved.get_json())
        self.assertNotIn(VALID_WAREHOUSE_KEY, saved.get_data(as_text=True))
        conn = saved.get_json()['connection']
        self.assertTrue(conn['warehouse_key_configured'])
        self.assertTrue(conn['warehouse_configured'])
        self.assertEqual(conn['warehouse_base_url'], 'https://menger.example')

        # Backup DB must strip warehouse_api_key!
        bio = app_module._backup_sqlite_file_to_bytes(app_module.DB_PATH)
        backup_path = Path(self.temp.name) / 'backup.db'
        backup_path.write_bytes(bio.getvalue())
        bconn = sqlite3.connect(str(backup_path))
        try:
            row = bconn.execute('SELECT api_key, warehouse_api_key FROM menger_connection WHERE id=1').fetchone()
            self.assertEqual(row, ('', ''))
        finally:
            bconn.close()

        # Test route reads live items via mocked requests.get
        api_payload = _resp(200, {
            'ok': True,
            'items': [{'id': 'wh-1', 'name': 'فستان تجريبي', 'quantity': 7, 'variants': []}],
            'pagination': {'limit': 20, 'offset': 0, 'next_offset': None},
        })
        with patch.object(warehouse_sync.requests, 'get', return_value=api_payload):
            res = self.client.post('/api/settings/menger/warehouse-test', json={}, headers=self.headers)
        self.assertEqual(res.status_code, 200, res.get_json())
        self.assertEqual(res.get_json()['count'], 1)
        self.assertNotIn(VALID_WAREHOUSE_KEY, res.get_data(as_text=True))

    def test_product_card_endpoints_csrf_link_toggle_and_sync(self):
        menger.save_connection(app_module.get_db(), {
            'source': 'lamsa-project',
            'warehouse_base_url': 'https://menger.example',
            'warehouse_api_key': VALID_WAREHOUSE_KEY,
        })
        menger.save_settings(app_module.get_db(), 'default', {'store_id': 'remote-lamsa'})
        app_module.get_db().commit()

        # CSRF required on PUT /warehouse
        no_csrf = self.client.put('/api/products/manage/P101/warehouse', json={'enabled': False})
        self.assertEqual(no_csrf.status_code, 403)

        # Cannot enable without selecting an item
        missing_item = self.client.put(
            '/api/products/manage/P101/warehouse',
            json={'enabled': True, 'warehouse_item_id': ''},
            headers=self.headers,
        )
        self.assertEqual(missing_item.status_code, 400)

        # Browse endpoint passes server-side remote_store_id
        browse_payload = _resp(200, {
            'ok': True,
            'items': [{
                'id': 'wh-101', 'name': 'فستان مخزن', 'sku': 'F-101', 'quantity': 4,
                'variants': [
                    {'id': 'v1', 'color': 'أسود', 'size': '42', 'quantity': 4},
                    {'id': 'v2', 'color': 'بيج', 'size': '44', 'quantity': 0},
                ],
                'linked_products': [{'product_id': 'rp-101', 'product_name': 'فستان', 'store_id': 'remote-lamsa', 'store_name': 'لمسة'}],
            }],
            'pagination': {'limit': 100, 'offset': 0, 'next_offset': None},
        })
        with patch.object(warehouse_sync.requests, 'get', return_value=browse_payload) as get_mock:
            res = self.client.get('/api/warehouse/items?q=فستان')
        self.assertEqual(res.status_code, 200, res.get_json())
        self.assertEqual(get_mock.call_args.kwargs['params']['store_id'], 'remote-lamsa')
        self.assertEqual(res.get_json()['items'][0]['id'], 'wh-101')

        # Link and enable from product card
        with patch.object(warehouse_sync.requests, 'get', return_value=browse_payload):
            linked = self.client.put('/api/products/manage/P101/warehouse', json={
                'enabled': True,
                'warehouse_item_id': 'wh-101',
                'warehouse_item_name': 'فستان مخزن',
                'warehouse_sku': 'F-101',
                'remote_product_id': 'rp-101',
            }, headers=self.headers)
        self.assertEqual(linked.status_code, 200, linked.get_json())
        body = linked.get_json()
        self.assertTrue(body['warehouse_link']['enabled'])
        self.assertEqual(body['warehouse_link']['last_quantity'], 4)
        self.assertEqual(body['stock_state'], 'available')

        # Manual sync updates quantity to 0 -> stock_state becomes 'out'!
        sold_out_payload = _resp(200, {
            'ok': True,
            'items': [{
                'id': 'wh-101', 'name': 'فستان مخزن', 'sku': 'F-101', 'quantity': 0,
                'variants': [{'id': 'v1', 'color': 'أسود', 'size': '42', 'quantity': 0}],
                'linked_products': [],
            }],
            'pagination': {'limit': 100, 'offset': 0, 'next_offset': None},
        })
        with patch.object(warehouse_sync.requests, 'get', return_value=sold_out_payload):
            synced = self.client.post('/api/products/manage/P101/warehouse/sync', json={}, headers=self.headers)
        self.assertEqual(synced.status_code, 200, synced.get_json())
        self.assertEqual(synced.get_json()['warehouse_link']['last_quantity'], 0)
        self.assertEqual(synced.get_json()['stock_state'], 'out')

        # GET /api/products/manage returns warehouse_link & warehouse_config
        managed = self.client.get('/api/products/manage').get_json()
        self.assertTrue(managed['warehouse_config']['configured'])
        p101 = managed['products'][0]
        self.assertTrue(p101['warehouse_link']['enabled'])
        self.assertEqual(p101['catalog_meta']['stock_state'], 'out')

        # Toggle OFF from product card restores manual stock_state ('available')!
        disabled = self.client.put('/api/products/manage/P101/warehouse', json={
            'enabled': False,
        }, headers=self.headers)
        self.assertEqual(disabled.status_code, 200, disabled.get_json())
        self.assertFalse(disabled.get_json()['warehouse_link']['enabled'])
        self.assertEqual(disabled.get_json()['stock_state'], 'available')


if __name__ == '__main__':
    unittest.main()
