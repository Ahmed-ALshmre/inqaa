"""Unit and integration tests for Zernio quotedMessageId reply tracking."""
import hashlib
import hmac
import json
import sqlite3
import unittest
from unittest.mock import Mock, patch

import account_app.app as app_module
from account_app import variant_inventory, zernio
from account_app.sales_runtime.cart import Catalog
from account_app.sales_runtime.entrypoint import Entrypoint
from account_app.sales_runtime.live import _outgoing_product_id, pending_input
from account_app.sales_runtime.store import Scope, Store


def _make_db():
    db = sqlite3.connect(':memory:')
    db.row_factory = sqlite3.Row
    db.execute('''CREATE TABLE orders (
        id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, customer_name TEXT, phone TEXT,
        province TEXT, address TEXT, product_id TEXT, product_name TEXT, color TEXT, size TEXT,
        notes TEXT, status TEXT DEFAULT 'new', order_items TEXT, created_at TEXT, store_id TEXT,
        product_total INTEGER, delivery_fee INTEGER, total_amount INTEGER, is_paid INTEGER DEFAULT 0
    )''')
    db.execute('''CREATE TABLE human_reviews (
        id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, store_id TEXT, message_text TEXT,
        image_url TEXT, candidates_json TEXT, reason TEXT, status TEXT, admin_reply TEXT,
        created_at TEXT, replied_at TEXT
    )''')
    db.execute('''CREATE TABLE customers (
        sender_id TEXT, store_id TEXT, name TEXT, gender TEXT, phone TEXT, province TEXT,
        address TEXT, lead_score INTEGER, lead_stage TEXT, page_id TEXT DEFAULT '',
        platform TEXT DEFAULT 'facebook'
    )''')
    db.execute('''CREATE TABLE IF NOT EXISTS sales_v2_live_routes (
        sender_id TEXT PRIMARY KEY, store_id TEXT, account_id TEXT,
        first_incoming_id INTEGER, handled_id INTEGER DEFAULT 0,
        control_revision INTEGER DEFAULT 0, channel TEXT DEFAULT 'zernio'
    )''')
    db.execute('''CREATE TABLE messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT, sender_id TEXT, direction TEXT, message_type TEXT,
        text TEXT, image_url TEXT, ad_id TEXT, ref TEXT, raw_payload TEXT, created_at TEXT,
        store_id TEXT, media_json TEXT
    )''')
    db.execute('''CREATE TABLE conversation_ad_context (
        sender_id TEXT PRIMARY KEY, message_id INTEGER, data TEXT
    )''')
    db.execute('''CREATE TABLE voice_interpretations (
        message_id INTEGER, store_id TEXT
    )''')
    variant_inventory.init(db)
    zernio.init_db(db)
    app_module.ai_jobs.init_db(db)
    Store(db).migrate()
    db.commit()
    return db


def _catalog_products():
    return [
        dict(
            product_id='P042', store_id='baraah-kids', product_name='قمصلة P042',
            price=18000, colors='أسود، رصاصي', sizes='من 4 الى 10 سنوات',
            selection_mode='age', size_system='age', age_min_months=48, age_max_months=120,
            audience='children', stock='متوفر', status='active',
            image_url='https://cdn.example/p042.jpg',
        ),
        dict(
            product_id='P028', store_id='baraah-kids', product_name='تراك ولادي بناتي',
            price=12000, colors='رصاصي، فستقي', sizes='من 5 الى 13 سنة',
            selection_mode='age', size_system='age', age_min_months=60, age_max_months=156,
            audience='children', stock='متوفر', status='active',
            image_url='https://cdn.example/p028.jpg',
        ),
        dict(
            product_id='P015', store_id='baraah-kids', product_name='فستان قديم متوقف',
            price=13000, colors='وردي', sizes='من 2 الى 7 سنوات',
            selection_mode='age', size_system='age', age_min_months=24, age_max_months=84,
            audience='girls', stock='نفذ', status='inactive',
            image_url='https://cdn.example/p015.jpg',
        ),
    ]


class ZernioQuotedReplyTests(unittest.TestCase):
    def setUp(self):
        self.db = _make_db()
        self.addCleanup(self.db.close)

    def test_store_and_resolve_with_strict_store_and_sender_isolation(self):
        zernio.record_message_product(
            self.db, 'baraah-kids', 'baraah-kids::zn-acc-u1',
            ['z-msg-100', 'meta-mid-100'],
            product_id='P042', direction='outgoing',
            text='قمصلة P042 — السعر 18 ألف',
        )
        # Same sender resolves via either Zernio message ID or platformMessageId
        self.assertEqual(
            zernio.resolve_quoted_message(self.db, 'baraah-kids', 'baraah-kids::zn-acc-u1', 'z-msg-100')['product_id'],
            'P042',
        )
        self.assertEqual(
            zernio.resolve_quoted_message(self.db, 'baraah-kids', 'baraah-kids::zn-acc-u1', 'meta-mid-100')['product_id'],
            'P042',
        )
        # Different sender or different store CANNOT access it
        self.assertIsNone(
            zernio.resolve_quoted_message(self.db, 'baraah-kids', 'baraah-kids::zn-acc-u2', 'z-msg-100')
        )
        self.assertIsNone(
            zernio.resolve_quoted_message(self.db, 'khuyoot', 'baraah-kids::zn-acc-u1', 'z-msg-100')
        )

    def test_link_incoming_image_product_backfills_only_matching_sender_and_url(self):
        url = 'https://scontent.example/photo1.jpg'
        zernio.record_message_product(
            self.db, 'baraah-kids', 's1', ['in-1', 'mid-in-1'],
            direction='incoming', image_url=url,
        )
        zernio.record_message_product(
            self.db, 'baraah-kids', 's2', ['in-2'],
            direction='incoming', image_url=url,
        )
        updated = zernio.link_incoming_image_product(self.db, 'baraah-kids', 's1', url, 'P042')
        self.assertEqual(updated, 2)
        self.assertEqual(zernio.resolve_quoted_message(self.db, 'baraah-kids', 's1', 'in-1')['product_id'], 'P042')
        self.assertIsNone(zernio.resolve_quoted_message(self.db, 'baraah-kids', 's2', 'in-2')['product_id'])

    def test_outgoing_product_id_never_guesses_on_multi_product_messages(self):
        scope = Scope('baraah-kids', 'zernio', 'acc1', 's1')
        Store(self.db)._ensure(scope)
        st = Store(self.db).snapshot(scope)['data']
        st['focus_product_id'] = 'P028'
        self.db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (json.dumps(st), scope.key))

        # Explicit product_id wins over focus
        self.assertEqual(_outgoing_product_id({'type': 'image', 'product_id': 'P042'}, self.db, scope), 'P042')
        # offered_single_product wins
        self.assertEqual(_outgoing_product_id({'type': 'text', 'offered_single_product': 'P042', 'text': 'هذا هو'}, self.db, scope), 'P042')
        # post_booking_upsell wins
        self.assertEqual(_outgoing_product_id({'type': 'text', 'post_booking_upsell': {'product_id': 'P042'}, 'text': 'إضافة'}, self.db, scope), 'P042')
        # Multi-product comparison message MUST return None (never guess focus!)
        self.assertIsNone(_outgoing_product_id({'type': 'text', 'offered_match_ids': ['P042', 'P028'], 'text': 'يا موديل عجبج؟'}, self.db, scope))
        # Single unambiguous text message uses focus_product_id
        self.assertEqual(_outgoing_product_id({'type': 'text', 'text': 'السعر 12 ألف'}, self.db, scope), 'P028')

    def test_runtime_resolves_quoted_product_over_more_recent_focus(self):
        prods = _catalog_products()
        decide = Mock(return_value={
            'intent': 'continue', 'changes': [], 'contact': {},
            'answer': {'facts': [], 'question_field': None, 'goal': 'confirm P042'},
        })
        entry = Entrypoint(
            self.db, lambda s: prods, lambda s, p: 5000, decide,
            writer=lambda ctx: [dict(type='text', text='هالموديل متوفر لعمر 6 سنوات 🌷')],
        )
        entry.migrate()
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'u-reply')
        # Simulate P028 being the current/most recent focus in state
        Store(self.db)._ensure(scope)
        st = Store(self.db).snapshot(scope)['data']
        st['focus_product_id'] = 'P028'
        st['focus_source'] = 'image'
        self.db.execute('UPDATE sales_v2_scopes SET data=? WHERE scope=?', (json.dumps(st), scope.key))
        self.db.commit()

        # Customer replies specifically to P042's message
        entry.receive(
            store_id='baraah-kids', channel='zernio', account_id='acc1', sender_id='u-reply',
            message_id='m-quote-1', text='أريد هاي قياس 6 سنوات',
            quoted_message={'id': 'z-msg-p042', 'product_id': 'P042', 'direction': 'outgoing', 'text': 'قمصلة P042 — السعر 18 ألف'},
        )
        after = Store(self.db).snapshot(scope)['data']
        self.assertEqual(after['focus_product_id'], 'P042')
        self.assertEqual(after['focus_source'], 'quoted_message')

    def test_runtime_extracts_product_code_from_quoted_text_and_blocks_inactive(self):
        prods = _catalog_products()
        cat = Catalog('baraah-kids', prods)
        entry = Entrypoint(self.db, lambda s: prods, lambda s, p: 5000, Mock())
        entry.migrate()
        scope = Scope('baraah-kids', 'zernio', 'acc1', 'u-code')
        Store(self.db)._ensure(scope)
        state = Store(self.db).snapshot(scope)['data']

        ref = entry.runtime.reference_for(scope, cat, state, {
            'text': 'أريد هاي',
            'quoted_message': {'id': 'q1', 'direction': 'outgoing', 'text': 'قمصلة P042 — السعر 18 ألف'},
        })
        self.assertEqual(ref, {'status': 'known', 'source': 'quoted_message', 'product_id': 'P042'})

        ref_inactive = entry.runtime.reference_for(scope, cat, state, {
            'text': 'أريد هاي',
            'quoted_message': {'id': 'q2', 'product_id': 'P015', 'direction': 'outgoing', 'text': 'فستان قديم'},
        })
        self.assertEqual(ref_inactive, {'status': 'unavailable', 'source': 'quoted_message', 'product_id': 'P015'})

    def test_pending_input_resolves_quoted_message_from_webhook_raw_payload(self):
        sender = 'baraah-kids::zn-acc1-abc'
        zernio.record_message_product(
            self.db, 'baraah-kids', sender, ['z-old-42'],
            product_id='P042', direction='outgoing', text='قمصلة P042 — السعر 18 ألف',
        )
        raw = {
            '_quoted_message_id': 'z-old-42',
            'entry': [{'messaging': [{'message': {'mid': 'zernio-acc1-m1', 'quoted_message_id': 'z-old-42'}}]}],
        }
        self.db.execute(
            '''INSERT INTO messages (sender_id, direction, message_type, text, raw_payload, created_at, store_id, media_json)
               VALUES (?, 'incoming', 'text', 'أريد هاي قياس 6 سنوات', ?, '2026-12-20T11:20:00+03:00', 'baraah-kids', '[]')''',
            (sender, json.dumps(raw, ensure_ascii=False)),
        )
        msg_id = self.db.execute('SELECT MAX(id) FROM messages').fetchone()[0]

        class DummyModule:
            pass
        mod = DummyModule()
        mod.zernio = zernio
        mod.message_media = lambda row: []
        mod.sales_engagement = Mock(timestamp=lambda v: None)
        mod.BAGHDAD_TZ = app_module.BAGHDAD_TZ

        row = {'sender_id': sender, 'store_id': 'baraah-kids', 'channel': 'zernio',
               'account_id': 'acc1', 'first_incoming_id': 1, 'handled_id': 0}
        payload, _ = pending_input(mod, self.db, row, msg_id, 0)
        self.assertEqual(payload['quoted_message']['product_id'], 'P042')
        self.assertEqual(payload['quoted_message']['id'], 'z-old-42')

    def test_zernio_webhook_extracts_quoted_message_id_and_indexes_incoming_ids(self):
        acc_id = 'a' * 24
        secret = 'test-secret-key'
        env = {
            'ZERNIO_BARAAH_KIDS_ENABLED': '1',
            'ZERNIO_WEBHOOK_SECRET': secret,
            'ZERNIO_ACCOUNTS': json.dumps({acc_id: {'store_id': 'baraah-kids', 'platform': 'facebook'}}),
        }
        self.db.execute('CREATE TABLE IF NOT EXISTS stores (store_id TEXT PRIMARY KEY)')
        self.db.execute("INSERT OR IGNORE INTO stores VALUES ('baraah-kids')")
        self.db.execute('CREATE TABLE IF NOT EXISTS zernio_tiktok_inbound (id INTEGER PRIMARY KEY)')
        self.db.commit()

        captured = {}

        def fake_async(body, subscriber_id, platform, outbound_id, **kwargs):
            captured['body'] = body
            captured['sender'] = subscriber_id

        event = {
            'id': 'ev-quoted-1',
            'event': 'message.received',
            'timestamp': '2026-12-20T08:20:00Z',
            'account': {'accountId': acc_id, 'platform': 'facebook'},
            'conversation': {'id': 'conv-1', 'participantId': 'user-123', 'participantName': 'أم علي'},
            'message': {
                'id': 'z-in-99',
                'platformMessageId': 'm_native_99',
                'conversationId': 'conv-1',
                'direction': 'incoming',
                'platform': 'facebook',
                'text': 'أريد هاي قياس 6 سنوات',
                'attachments': [],
                'sentAt': '2026-12-20T08:20:00Z',
                'metadata': {'quotedMessageId': 'z-out-42'},
            },
        }
        raw_bytes = json.dumps(event).encode()
        sig = hmac.new(secret.encode(), raw_bytes, hashlib.sha256).hexdigest()

        client = app_module.app.test_client()
        with patch.dict('os.environ', env), \
                patch.object(app_module, 'get_db', return_value=self.db), \
                patch.object(app_module, 'get_or_create_customer', return_value=None), \
                patch.object(app_module, '_process_manychat_webhook_async', side_effect=fake_async):
            resp = client.post('/zernio/webhook/baraah-kids', data=raw_bytes,
                               content_type='application/json',
                               headers={'X-Zernio-Signature': sig})
        self.assertEqual(resp.status_code, 200, resp.get_data(as_text=True))
        self.assertEqual(captured['body']['_quoted_message_id'], 'z-out-42')
        self.assertEqual(
            captured['body']['entry'][0]['messaging'][0]['message']['quoted_message_id'],
            'z-out-42',
        )
        # Incoming IDs indexed under both Zernio id and platformMessageId
        self.assertIsNotNone(zernio.resolve_quoted_message(self.db, 'baraah-kids', captured['sender'], 'z-in-99'))
        self.assertIsNotNone(zernio.resolve_quoted_message(self.db, 'baraah-kids', captured['sender'], 'm_native_99'))
        self.assertEqual(captured['body']['_platform_message_id'], 'm_native_99')

    def test_zernio_send_includes_reply_to_on_facebook_and_skips_instagram(self):
        acc_fb = 'b' * 24
        acc_ig = 'c' * 24
        sender_fb = f'baraah-kids::zn-{acc_fb}-fbuser'
        sender_ig = f'baraah-kids::zn-{acc_ig}-iguser'
        self.db.execute(
            'INSERT INTO zernio_conversations VALUES (?,?,?,?,?,?)',
            (sender_fb, acc_fb, 'conv-fb', 'p-fb', 'facebook', 'baraah-kids'),
        )
        self.db.execute(
            'INSERT INTO zernio_conversations VALUES (?,?,?,?,?,?)',
            (sender_ig, acc_ig, 'conv-ig', 'p-ig', 'instagram', 'baraah-kids'),
        )
        self.db.commit()

        class DummyMod:
            def get_db(inner):
                return self.db
            ai_jobs = Mock(active_job=Mock(get=Mock(return_value=None)))

        captured_payloads = []

        def fake_post(url, json=None, headers=None, timeout=None, allow_redirects=None):
            captured_payloads.append(json)
            return Mock(
                status_code=200,
                json=lambda: {'success': True, 'data': {'messageId': 'z-sent-1', 'platformMessageId': 'mid.sent.1'}},
            )

        env = {
            'ZERNIO_BARAAH_KIDS_ENABLED': '1',
            'ZERNIO_API_KEY': 'test-token-123',
            'ZERNIO_ACCOUNTS': json.dumps({
                acc_fb: {'store_id': 'baraah-kids', 'platform': 'facebook'},
                acc_ig: {'store_id': 'baraah-kids', 'platform': 'instagram'},
            }),
        }
        with patch.dict('os.environ', env):
            res_fb = zernio.send(DummyMod(), sender_fb, [{'type': 'text', 'text': 'تدللين عيوني'}],
                                 post=fake_post, reply_to='mid.cust.42')
            res_ig = zernio.send(DummyMod(), sender_ig, [{'type': 'text', 'text': 'تدللين عيوني'}],
                                 post=fake_post, reply_to='mid.ig.42')
        self.assertTrue(res_fb['ok'])
        self.assertEqual(res_fb['replied_to'], 'mid.cust.42')
        self.assertEqual(res_fb['platform_message_id'], 'mid.sent.1')
        self.assertEqual(captured_payloads[0]['replyTo'], 'mid.cust.42')
        self.assertTrue(res_ig['ok'])
        self.assertNotIn('replyTo', captured_payloads[1])
        self.assertNotIn('replied_to', res_ig)

    def test_dashboard_messages_api_exposes_quoted_message_preview_for_customer_and_bot(self):
        sender = 'baraah-kids::zn-acc1-ui'
        # 1) Original photo message sent by bot
        self.db.execute(
            '''INSERT INTO messages (sender_id, direction, message_type, text, image_url, raw_payload, created_at, store_id, media_json)
               VALUES (?, 'outgoing', 'image', 'قمصلة P042 — السعر 18 ألف', 'https://cdn.example/p042.jpg', ?, '2026-12-20T11:20:00+03:00', 'baraah-kids', ?)''',
            (sender, json.dumps({'sender_type': 'ai', 'provider_id': 'z-out-42', '_platform_message_id': 'mid.out.42'}),
             json.dumps([{'type': 'image', 'url': 'https://cdn.example/p042.jpg'}])),
        )
        orig_id = self.db.execute('SELECT MAX(id) FROM messages').fetchone()[0]
        # 2) Customer quotes that exact photo message
        self.db.execute(
            '''INSERT INTO messages (sender_id, direction, message_type, text, raw_payload, created_at, store_id, media_json)
               VALUES (?, 'incoming', 'text', 'أريد هاي قياس 6 سنوات', ?, '2026-12-20T11:21:00+03:00', 'baraah-kids', '[]')''',
            (sender, json.dumps({'_quoted_message_id': 'mid.out.42', '_platform_message_id': 'mid.in.99'})),
        )
        cust_id = self.db.execute('SELECT MAX(id) FROM messages').fetchone()[0]
        # 3) Bot quote-replies back to the customer message
        self.db.execute(
            '''INSERT INTO messages (sender_id, direction, message_type, text, raw_payload, created_at, store_id, media_json)
               VALUES (?, 'outgoing', 'text', 'متوفرة لعمر 6 سنوات عيوني 🌷', ?, '2026-12-20T11:21:15+03:00', 'baraah-kids', '[]')''',
            (sender, json.dumps({'sender_type': 'ai', '_quoted_message_id': 'mid.in.99', '_reply_to_local_id': cust_id})),
        )
        self.db.commit()

        client = app_module.app.test_client()
        with client.session_transaction() as sess:
            sess['logged_in'] = True
            sess['dash_authed'] = True
            sess['store_id'] = 'baraah-kids'
        with patch.object(app_module, 'get_db', return_value=self.db), \
                patch.object(app_module, 'current_store_id', return_value='baraah-kids'), \
                patch.object(app_module, '_dash_require', lambda fn: fn):
            with app_module.app.test_request_context(f'/api/conversations/{sender}/messages'):
                resp = app_module.api_conversation_messages.__wrapped__(sender)
        data = resp.get_json()
        msgs = data['messages']
        self.assertEqual(len(msgs), 3)
        # Customer message shows preview of bot's original P042 photo & text
        q_cust = msgs[1]['quoted_message']
        self.assertEqual(q_cust['id'], orig_id)
        self.assertEqual(q_cust['image_url'], 'https://cdn.example/p042.jpg')
        self.assertIn('P042', q_cust['text'])
        self.assertEqual(q_cust['direction'], 'outgoing')
        # Bot reply shows preview of customer's message
        q_bot = msgs[2]['quoted_message']
        self.assertEqual(q_bot['id'], cust_id)
        self.assertIn('أريد هاي', q_bot['text'])
        self.assertEqual(q_bot['direction'], 'incoming')

    def test_dashboard_send_rejects_cross_sender_reply_to_and_forwards_valid_reply_to(self):
        sender_a = 'baraah-kids::zn-acc1-a'
        sender_b = 'baraah-kids::zn-acc1-b'
        self.db.execute(
            "INSERT INTO customers (sender_id, store_id, name, gender) VALUES (?, 'baraah-kids', 'A', 'female')",
            (sender_a,),
        )
        self.db.execute(
            '''INSERT INTO messages (sender_id, direction, message_type, text, raw_payload, created_at, store_id, media_json)
               VALUES (?, 'incoming', 'text', 'رسالة الزبون A', ?, '2026-12-20T11:20:00+03:00', 'baraah-kids', '[]')''',
            (sender_a, json.dumps({'_platform_message_id': 'mid.a.1'})),
        )
        msg_a_id = self.db.execute('SELECT MAX(id) FROM messages').fetchone()[0]
        self.db.execute(
            '''INSERT INTO messages (sender_id, direction, message_type, text, raw_payload, created_at, store_id, media_json)
               VALUES (?, 'incoming', 'text', 'رسالة الزبون B', ?, '2026-12-20T11:20:00+03:00', 'baraah-kids', '[]')''',
            (sender_b, json.dumps({'_platform_message_id': 'mid.b.1'})),
        )
        msg_b_id = self.db.execute('SELECT MAX(id) FROM messages').fetchone()[0]
        self.db.commit()

        send_mock = Mock(return_value={'ok': True, 'provider_id': 'z-m-1', 'platform_message_id': 'mid.m.1', 'replied_to': 'mid.a.1'})
        with patch.object(app_module, 'get_db', return_value=self.db), \
                patch.object(app_module, 'current_store_id', return_value='baraah-kids'), \
                patch.object(app_module.zernio, 'enabled_for_store', return_value=True), \
                patch.object(app_module, 'apply_dashboard_ai_checkout', return_value=('هلا بيج', {'manual_reply': True}, None)), \
                patch.object(app_module, 'send_text_via_manychat_detailed', send_mock), \
                patch.object(app_module, 'finish_staff_reply', return_value=False):
            # Cross-sender reply_to MUST be rejected (404)
            with app_module.app.test_request_context(
                f'/api/conversations/{sender_a}/send', method='POST',
                json={'text': 'هلا بيج', 'reply_to_message_id': msg_b_id},
            ):
                bad = app_module.api_send_message.__wrapped__.__wrapped__(sender_a)
            self.assertEqual(bad[1], 404)
            # Valid same-sender reply_to forwards platformMessageId
            with app_module.app.test_request_context(
                f'/api/conversations/{sender_a}/send', method='POST',
                json={'text': 'هلا بيج', 'reply_to_message_id': msg_a_id},
            ):
                ok_resp = app_module.api_send_message.__wrapped__.__wrapped__(sender_a)
            self.assertEqual(ok_resp.status_code, 200)
            self.assertEqual(send_mock.call_args.kwargs['reply_to'], 'mid.a.1')

    def test_zernio_extract_incoming_quote_top_level_metadata_quoted_message_and_reply_to(self):
        # 1) Official Zernio format: top-level data.metadata.quotedMessage with both platformMessageId and messageId
        ev_top = {
            'id': 'ev-q-top',
            'event': 'message.received',
            'metadata': {
                'quotedMessage': {
                    'messageId': 'z-internal-55',
                    'platformMessageId': 'm_fb_55',
                    'text': 'هاي موجوده',
                    'direction': 'outgoing',
                }
            },
            'message': {
                'id': 'z-in-56',
                'platformMessageId': 'm_fb_56',
                'text': 'وبيج',
            },
        }
        q1 = zernio.extract_incoming_quote(ev_top)
        self.assertEqual(q1['ids'], ['m_fb_55', 'z-internal-55'])
        self.assertEqual(q1['primary_id'], 'm_fb_55')
        self.assertEqual(q1['inline'], {'text': 'هاي موجوده', 'direction': 'outgoing'})

        # 2) Meta Messenger native reply_to.mid nested under message or metadata
        ev_meta = {
            'message': {
                'id': 'z-in-77',
                'platformMessageId': 'm_fb_77',
                'reply_to': {'mid': 'm_fb_70'},
            }
        }
        q2 = zernio.extract_incoming_quote(ev_meta)
        self.assertEqual(q2['ids'], ['m_fb_70'])

        # 3) Top-level metadata.quotedMessageId string
        ev_str = {
            'metadata': {'quotedMessageId': 'm_fb_88'},
            'message': {'id': 'z-in-89', 'platformMessageId': 'm_fb_89', 'text': 'بشكد'},
        }
        q3 = zernio.extract_incoming_quote(ev_str)
        self.assertEqual(q3['ids'], ['m_fb_88'])

    def test_webhook_top_level_quoted_message_resolves_by_internal_or_platform_id_in_dashboard_and_runtime(self):
        self.db.execute('CREATE TABLE IF NOT EXISTS stores (store_id TEXT PRIMARY KEY)')
        self.db.execute("INSERT OR IGNORE INTO stores VALUES ('baraah-kids')")
        self.db.commit()
        acc_id = 'd' * 24
        secret = 'test-zernio-secret-2'
        env = {
            'ZERNIO_BARAAH_KIDS_ENABLED': '1',
            'ZERNIO_WEBHOOK_SECRET': secret,
            'ZERNIO_ACCOUNTS': json.dumps({acc_id: {'store_id': 'baraah-kids', 'platform': 'facebook'}}),
        }
        captured = {}

        def fake_async(body, sender_id, platform, outbound, background_after_intake=False, signed_channel=None):
            captured['body'] = body
            captured['sender'] = sender_id

        event = {
            'id': 'ev-quoted-top-1',
            'event': 'message.received',
            'timestamp': '2026-12-20T09:00:00Z',
            'account': {'accountId': acc_id, 'platform': 'facebook'},
            'conversation': {'id': 'conv-top-1', 'participantId': 'user-top-1', 'participantName': 'Zamen Ka'},
            'metadata': {
                'quotedMessage': {
                    'messageId': 'z-staff-100',
                    'platformMessageId': 'm_fb_staff_100',
                    'text': 'هاي موجوده',
                }
            },
            'message': {
                'id': 'z-in-101',
                'platformMessageId': 'm_fb_in_101',
                'conversationId': 'conv-top-1',
                'direction': 'incoming',
                'platform': 'facebook',
                'text': 'وبيج',
                'attachments': [],
                'sentAt': '2026-12-20T09:00:00Z',
            },
        }
        raw_bytes = json.dumps(event).encode()
        sig = hmac.new(secret.encode(), raw_bytes, hashlib.sha256).hexdigest()

        client = app_module.app.test_client()
        with patch.dict('os.environ', env), \
                patch.object(app_module, 'get_db', return_value=self.db), \
                patch.object(app_module, 'get_or_create_customer', return_value=None), \
                patch.object(app_module, '_process_manychat_webhook_async', side_effect=fake_async):
            resp = client.post('/zernio/webhook/baraah-kids', data=raw_bytes,
                               content_type='application/json',
                               headers={'X-Zernio-Signature': sig})
        self.assertEqual(resp.status_code, 200)
        sender = captured['sender']
        body = captured['body']
        self.assertEqual(body['_quoted_message_ids'], ['m_fb_staff_100', 'z-staff-100'])

        # Suppose staff message was saved ONLY with Zernio internal provider_id='z-staff-100' (not platformMessageId)
        self.db.execute(
            '''INSERT INTO messages (sender_id, direction, message_type, text, raw_payload, created_at, store_id, media_json)
               VALUES (?, 'outgoing', 'text', 'هاي موجوده', ?, '2026-12-20T11:55:10+03:00', 'baraah-kids', '[]')''',
            (sender, json.dumps({'sender_type': 'staff', 'provider_id': 'z-staff-100'})),
        )
        staff_local_id = self.db.execute('SELECT MAX(id) FROM messages').fetchone()[0]
        self.db.execute(
            '''INSERT INTO messages (sender_id, direction, message_type, text, raw_payload, created_at, store_id, media_json)
               VALUES (?, 'incoming', 'text', 'وبيج', ?, '2026-12-20T11:56:03+03:00', 'baraah-kids', '[]')''',
            (sender, json.dumps(body)),
        )
        self.db.commit()

        with patch.object(app_module, 'get_db', return_value=self.db), \
                patch.object(app_module, 'current_store_id', return_value='baraah-kids'):
            with app_module.app.test_request_context(f'/api/conversations/{sender}/messages'):
                api_resp = app_module.api_conversation_messages.__wrapped__(sender)
        msgs = api_resp.get_json()['messages']
        self.assertEqual(msgs[1]['quoted_message']['id'], staff_local_id)
        self.assertEqual(msgs[1]['quoted_message']['text'], 'هاي موجوده')

    def test_link_incoming_image_product_and_record_inside_store_transaction_never_raise_conflict(self):
        sender = 'baraah-kids::zn-acc1-txclean'
        zernio.record_message_product(
            self.db, 'baraah-kids', sender, ['z-img-1', 'm_img_1'],
            direction='incoming', image_url='https://cdn.example/img1.jpg',
        )
        self.db.commit()
        self.assertFalse(self.db.in_transaction)

        # Calling link_incoming_image_product outside a transaction must commit cleanly (never leave in_transaction=True)
        updated = zernio.link_incoming_image_product(
            self.db, 'baraah-kids', sender, 'https://cdn.example/img1.jpg', 'P042',
        )
        self.assertEqual(updated, 2)
        self.assertFalse(self.db.in_transaction)

        # Calling resolve_quoted_message must not open a transaction either
        resolved = zernio.resolve_quoted_message(self.db, 'baraah-kids', sender, 'm_img_1')
        self.assertEqual(resolved['product_id'], 'P042')
        self.assertFalse(self.db.in_transaction)

        # Immediately opening Store(db).transaction() must succeed without Conflict('transaction_already_open')
        store = Store(self.db)
        with store.transaction():
            # Recording an outgoing message inside an active Store transaction must not break the transaction
            zernio.record_message_product(
                self.db, 'baraah-kids', sender, ['z-out-tx-1'],
                product_id='P042', direction='outgoing', text='سعرها 18 ألف',
            )
            self.assertTrue(self.db.in_transaction)
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(
            zernio.resolve_quoted_message(self.db, 'baraah-kids', sender, 'z-out-tx-1')['product_id'],
            'P042',
        )

    def test_multi_photo_native_per_photo_reply_to_on_messenger_and_fallback_on_instagram(self):
        from account_app.sales_runtime import live as sales_runtime_live
        from account_app.sales_runtime.cart import Catalog
        from account_app.sales_runtime.response import Responses

        sender_fb = 'baraah-kids::zn-acc1-multi-fb'
        sender_ig = 'baraah-kids::zn-acc2-multi-ig'
        self.db.execute(
            'INSERT INTO zernio_conversations VALUES (?,?,?,?,?,?)',
            (sender_fb, 'a' * 24, 'conv-fb-m', 'p-fb-m', 'facebook', 'baraah-kids'),
        )
        self.db.execute(
            'INSERT INTO zernio_conversations VALUES (?,?,?,?,?,?)',
            (sender_ig, 'b' * 24, 'conv-ig-m', 'p-ig-m', 'instagram', 'baraah-kids'),
        )
        # Insert 3 separate incoming photo messages on Facebook Messenger
        urls = [
            'https://cdn.example/c-photo-1.jpg',
            'https://cdn.example/c-photo-2.jpg',
            'https://cdn.example/c-photo-3.jpg',
        ]
        mids = ['mid.fb.p1', 'mid.fb.p2', 'mid.fb.p3']
        local_ids = []
        for idx, (u, m) in enumerate(zip(urls, mids), 1):
            self.db.execute(
                '''INSERT INTO messages (sender_id, direction, message_type, text, image_url, raw_payload, created_at, store_id, media_json)
                   VALUES (?, 'incoming', 'image', '', ?, ?, ?, 'baraah-kids', ?)''',
                (sender_fb, u, json.dumps({'_platform_message_id': m}),
                 f'2026-12-20T12:10:0{idx}+03:00', json.dumps([{'type': 'image', 'url': u}])),
            )
            local_ids.append(self.db.execute('SELECT MAX(id) FROM messages').fetchone()[0])
        self.db.commit()

        class DummyMod:
            zernio = zernio
            sales_engagement = app_module.sales_engagement
            BAGHDAD_TZ = app_module.BAGHDAD_TZ

            def message_media(inner, row):
                return json.loads(row['media_json'] or '[]')

        row = {'sender_id': sender_fb, 'store_id': 'baraah-kids', 'channel': 'zernio',
               'account_id': 'a' * 24, 'first_incoming_id': local_ids[0], 'handled_id': 0}
        ev_payload, _ = sales_runtime_live.pending_input(DummyMod(), self.db, row, local_ids[-1], 0)
        self.assertEqual(len(ev_payload['photo_sources']), 3)
        self.assertTrue(all(ev_payload['photo_sources'][u]['native_reply'] for u in urls))
        self.assertEqual([ev_payload['photo_sources'][u]['platform_id'] for u in urls], mids)

        # Build Responses and simulate 3-photo observation: Photo 1=P042 (available), Photo 2=P028 (sold out), Photo 3=unknown
        base_prods = _catalog_products()
        products = [
            {**base_prods[0], 'stock': 'متوفر'},
            {**base_prods[1], 'stock': 'نفذ'},
        ]
        catalog = Catalog('baraah-kids', products)
        store = Store(self.db)
        scope = Scope('baraah-kids', 'zernio', 'a' * 24, sender_fb)
        ev = store.append(scope, f'incoming:{local_ids[-1]}', kind='message', actor='customer', payload=ev_payload)
        snap = store.snapshot(scope)
        def _set_obs(st):
            st.setdefault('media_observations', {})[str(ev['id'])] = {
                'status': 'ambiguous',
                'product_ids': ['P042', 'P028'],
                'positions': [
                    {'product_id': 'P042'},
                    {'product_id': 'P028'},
                    {},
                ],
            }
            return {'ok': True}

        store.apply(scope, 'obs-multi', snap['version'], {}, _set_obs)

        def fake_photos(prod, colors, *, include_unavailable=False):
            return [dict(type='image', url=f"https://example.test/product_image/{prod['product_id']}.jpg",
                         product_id=prod['product_id'], color='')]

        def fake_writer(ctx):
            return [
                {'type': 'text', 'text': 'هاي القمصلة متوفرة وسعرها 18 ألف.'},
                {'type': 'text', 'text': 'هذا التراك حالياً مخلص.'},
                {'type': 'text', 'text': 'تحبين نثبتلج الأولى؟'},
            ]

        responses = Responses(store, lambda s: catalog, fake_writer, product_photos=fake_photos)
        parts = responses.ask_about_photo(
            scope, ev['id'], store.snapshot(scope)['version'], catalog,
            '', [], [], {'omit_welcome': False, 'omit_return_salam': False},
            'product-detail', multiple=True, matched_product_ids=['P042', 'P028'],
        )
        # Expect 3 text replies quoting each of the 3 exact customer photos (NO duplicate catalog image spam!)
        self.assertEqual([p['type'] for p in parts], ['text', 'text', 'text'])
        self.assertEqual(parts[0]['reply_to_platform_id'], 'mid.fb.p1')
        self.assertEqual(parts[0]['reply_to_local_id'], local_ids[0])
        self.assertEqual(parts[1]['reply_to_platform_id'], 'mid.fb.p2')
        self.assertEqual(parts[1]['reply_to_local_id'], local_ids[1])
        self.assertEqual(parts[2]['reply_to_platform_id'], 'mid.fb.p3')
        self.assertEqual(parts[2]['reply_to_local_id'], local_ids[2])

        # Verify delivery_callbacks sends EACH bubble with its own reply_to and does NOT quote a 4th closing bubble
        sent_calls = []
        saved_metas = []

        class SendDummyMod:
            class zernio:
                extract_stored_quote_info = staticmethod(zernio.extract_stored_quote_info)
                resolve_reply_to_platform_id = staticmethod(zernio.resolve_reply_to_platform_id)
                record_message_product = staticmethod(zernio.record_message_product)

                @staticmethod
                def send(_mod, _sender, msgs, *, operation_key=None, reply_to=None):
                    sent_calls.append((msgs[0]['text'], reply_to))
                    idx_s = len(sent_calls)
                    res = {'ok': True, 'provider_id': f'z-out-{idx_s}'}
                    if reply_to:
                        res['replied_to'] = reply_to
                    return res

            @staticmethod
            def save_message(_db, _sender, _dir, _kind, _text, _img, raw_payload=None, commit=False):
                saved_metas.append(dict(raw_payload or {}))
                return len(saved_metas)

            @staticmethod
            def save_conversation_message(*args, **kwargs):
                return None

        send_cb, record_cb = sales_runtime_live.delivery_callbacks(SendDummyMod, self.db, scope, local_ids[-1], lambda _s: True)
        all_parts = parts + [{'type': 'text', 'text': 'ياهو عجبج أكثر عيوني؟'}]
        for i, pt in enumerate(all_parts, 1):
            rcpt = send_cb(pt, f'key-{i}')
            record_cb(pt, rcpt['provider_id'])

        self.assertEqual([r for _, r in sent_calls], ['mid.fb.p1', 'mid.fb.p2', 'mid.fb.p3', None])
        self.assertEqual([m.get('_reply_to_local_id') for m in saved_metas], [local_ids[0], local_ids[1], local_ids[2], None])


if __name__ == '__main__':
    unittest.main()
