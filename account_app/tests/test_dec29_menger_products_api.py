"""Menger creates, reprices, stops and deletes products of «نسمة طفل» only."""
import base64
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import account_app.app as m

KEY, STORE = 'p' * 32, 'nasmat-tifl'
PNG = b'\x89PNG\r\n\x1a\n' + b'0' * 40


class MengerProducts(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.file = root / 'products.json'
        self.file.write_text(json.dumps([dict(store_id='baraah-kids', product_id='P001', product_name='قمصلة',
                                              price='18000', status='active', stock='متوفر')]), encoding='utf-8')
        for name, value in (('DB_PATH', str(root / 'a.db')), ('PRODUCTS_FILE', str(self.file)), ('UPLOADS_DIR', str(root / 'up'))):
            p = patch.object(m, name, value); p.start(); self.addCleanup(p.stop)
        p = patch.dict(os.environ, {'INQAA_MESSAGE_KEY': KEY, 'INQAA_PRODUCTS_KEY': ''}); p.start(); self.addCleanup(p.stop)
        self.addCleanup(self.temp.cleanup)
        m.init_db()
        self.client = m.app.test_client()

    def call(self, method, path='', key=KEY, store=STORE, **data):
        kind = 'json' if method in ('post', 'patch') else 'query_string'
        return getattr(self.client, method)('/api/menger/products' + path, headers={'X-Menger-Key': key},
                                            **{kind: dict(data, store_id=store)})

    def create(self, identity='m-1', **data):
        return self.call('post', menger_product_id=identity, **{**dict(name='تراك بناتي', price=16000), **data})

    def catalog(self, store=STORE):
        with m.app.app_context():
            return {p['product_id']: p for p in m.load_products_from_file(store)}

    def sellable(self):
        with m.app.app_context():
            token = m._current_store_id.set(STORE)
            try:
                return {p['product_id']: m.product_albums.stock_state(p) for p in m.load_active_products(m.get_db())}
            finally:
                m._current_store_id.reset(token)

    def test_key_and_store_are_required(self):
        self.assertEqual(401, self.create(key='x' * 32).status_code)
        with patch.dict(os.environ, INQAA_PRODUCTS_KEY='n' * 32):
            self.assertEqual(401, self.create().status_code)
            self.assertEqual(201, self.create(key='n' * 32).status_code)
        with patch.dict(os.environ, INQAA_MESSAGE_KEY=''):
            self.assertEqual(401, self.create(key='').status_code)
        self.assertEqual(403, self.create('m-9', store='baraah-kids').status_code)
        mixed = self.client.post('/api/menger/products?store_id=baraah-kids', headers={'X-Menger-Key': KEY},
                                 json=dict(store_id=STORE, menger_product_id='m-9', name='تراك', price=16000))
        self.assertEqual(400, mixed.status_code)
        self.assertEqual(['قمصلة'], [p['product_name'] for p in self.catalog('baraah-kids').values()])

    def test_create_is_complete_and_a_retry_never_duplicates(self):
        made = self.create(colors=['وردي', 'كريمي'], sizes='من 1 الى 6 سنوات', audience='بناتي', product_type='تراك',
                           image_urls=['https://cdn.example/a.jpg'], images_base64=[base64.b64encode(PNG).decode()])
        self.assertEqual(201, made.status_code, made.json)
        self.assertEqual(('P001', []), (made.json['product']['product_id'], made.json['product']['missing']))
        self.assertEqual((200, False), (self.create().status_code, self.create().json['created']))
        product, = self.catalog().values()
        self.assertEqual(('تراك بناتي', 'تراك بناتي', '16000', 'وردي، كريمي', 'girls', 'tracksuits'), tuple(product[k] for k in (
            'product_name', 'order_name', 'price', 'colors', 'audience', 'product_type')))
        self.assertEqual(2, len(product['image_url']))
        self.assertEqual({'P001': 'available'}, self.sellable())
        self.assertEqual(['m-1'], [p['menger_product_id'] for p in self.call('get').json['products']])

    def test_price_stop_and_availability_keep_the_other_details(self):
        self.create(sizes='من 1 الى 6 سنوات', fabric='قطن')
        self.assertEqual('14000', self.call('patch', '/m-1', price='14000').json['product']['price'])
        self.assertEqual('stopped', self.call('patch', '/m-1', status='stopped').json['product']['status'])
        self.assertEqual({}, self.sellable())
        self.call('patch', '/m-1', status='active', available=False)
        self.assertEqual({'P001': 'out'}, self.sellable())
        product = self.catalog()['P001']
        self.assertEqual(('14000', 'قطن', 'من 1 الى 6 سنوات'), (product['price'], product['fabric'], product['sizes']))

    def test_delete_is_repeatable_and_its_code_is_never_reused(self):
        self.create()
        self.assertEqual([200, 200], [self.call('delete', '/m-1').status_code for _ in range(2)])
        self.assertEqual(({}, 1), (self.catalog(), len(self.catalog('baraah-kids'))))
        self.assertEqual(404, self.call('patch', '/m-1', price=15000).status_code)
        self.assertEqual('P002', self.create('m-2').json['product']['product_id'])
        self.assertEqual('P003', self.create().json['product']['product_id'])
        self.assertEqual(404, self.call('delete', '/never').status_code)

    def test_wrong_values_change_nothing(self):
        self.create()
        before = self.file.read_text(encoding='utf-8')
        for data in (dict(price=16), dict(price='16 الف'), dict(price=True), dict(price=-5), dict(status='off'), dict(name=' '),
                     dict(available='نعم'), dict(image_urls=['http://x/a.jpg']), dict(images_base64=['aGVsbG8=']),
                     dict(audience='كائنات'), dict(prise=16000), {}):
            with self.subTest(data=data):
                self.assertEqual(400, self.call('patch', '/m-1', **data).status_code)
        self.assertEqual(400, self.call('post', menger_product_id='m-3', name='بلا سعر').status_code)
        self.assertEqual(400, self.create('../m').status_code)
        self.assertEqual(before, self.file.read_text(encoding='utf-8'))


if __name__ == '__main__':
    unittest.main()
