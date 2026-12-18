"""Offline checks for booking, amendments, and proof at the send boundary."""
import json
import unittest
from unittest.mock import Mock

from account_app import checkout, menger, order_actions, product_variants
from account_app.sales_runtime import contact, copy_guard, delivery, facts
from account_app.sales_runtime.entrypoint import Entrypoint
from account_app.sales_runtime.store import Scope, Conflict
from account_app.tests.test_post_v3_fixes import _make_db, _sample_baraah_products, FakeWriter, _photos_fn


class Receipts(unittest.TestCase):
    def setUp(self):
        self.db = _make_db()
        self.addCleanup(self.db.close)
        self.products = _sample_baraah_products()
        self.scope = Scope('baraah-kids', 'zernio', 'test', 'buyer')
        self.selection = dict(product_id='P034', age_months=72, color='اسود')
        self.entry = Entrypoint(
            self.db, lambda _: self.products, lambda *_: 5000,
            decide=lambda _: dict(intent='buy', changes=[dict(values=self.selection)],
                                  contact={}, answer=dict(facts=[], question_field=None)),
            media=lambda *_: dict(status='matched', product_ids=['P039']),
            writer=FakeWriter(), product_photos=_photos_fn)
        self.entry.migrate()

    def send(self, mid, text, **kwargs):
        self.db.execute("UPDATE sales_v2_outbox SET status='accepted'")
        self.db.commit()
        return self.entry.receive(store_id=self.scope.store, channel='zernio', account_id='test',
                                  sender_id='buyer', message_id=str(mid), text=text, **kwargs)

    def buy(self, color='اسود'):
        self.selection['color'] = color
        return self.send(1, f'احجزلي قمصلة عمر 6 {color} كركوك حي النصر 07700000001',
                         ad=dict(ad_id='120252420612220095'))

    def extra(self, text='ورايد هذا قطعة 6 سنوات'):
        return self.send(2, text, media_kind='image', media_ref=['image'])

    def last(self):
        return json.loads(self.db.execute('SELECT payload FROM sales_v2_outbox ORDER BY id DESC LIMIT 1').fetchone()[0])

    def order(self):
        rows = self.db.execute('SELECT * FROM orders').fetchall()
        self.assertEqual(len(rows), 1)
        return dict(rows[0])

    def prepare(self, sent=False):
        oid = self.order()['id']
        task = self.db.execute("SELECT payload FROM sales_v2_order_tasks WHERE kind='fulfillment'").fetchone()
        menger.enqueue(self.db, oid, json.loads(task[0]), self.products)
        self.db.execute("UPDATE sales_v2_order_tasks SET status='prepared' WHERE kind='fulfillment'")
        if sent:
            self.db.execute("UPDATE menger_deliveries SET status='sent',attempts=1,remote_order_id='remote'")
        self.db.commit()

    def test_delivery_address_and_age(self):
        a = contact.declarations('سماوي المملحه\n07700000001', {})
        b = contact.declarations('المثني\nالمملحه', {})
        self.assertEqual(a['address'], b['address'])
        self.assertEqual(a['province'], 'المثنى')
        self.assertNotIn('address', contact.declarations('سماوي', {}))
        self.assertEqual(product_variants.child_age('عمر عشره\nاقصد عمر سته'), 6)
        self.assertEqual(facts.requested_fields('ممكن اعرف التوصيل اشوكت'), ['delivery_time'])

    def test_booking_after_fragmented_address(self):
        self.send(1, 'تمام ثبت الحجز اسود عمر 6', ad=dict(ad_id='120252420612220095'))
        self.send(2, '07700000001')
        self.assertFalse(self.db.execute('SELECT * FROM orders').fetchone())
        self.assertEqual(self.send(3, 'المثني\nالمملحه')['action'], 'booked')
        self.assertEqual(self.order()['phone'], '07700000001')
        self.assertEqual(self.order()['province'], 'المثنى')

    def test_writer_cannot_invent_receipt(self):
        for text in ('تدللين حياتي ثبتت كل بياناتج يمي', 'تم تثبيت الطلب', 'طلبج مثبت', 'ثبتتلج الطلب'):
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, 'reply.booking'):
                copy_guard.validate_fulfillment([dict(type='text', text=text)], {})
        for text in ('انضاف طقم الجنز', 'ضفتلج القطعة', 'تمت الإضافة', 'تم تعديل الطلب', 'لغيت طلبج'):
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, 'reply.booking'):
                copy_guard.validate_fulfillment([dict(type='text', text=text)], dict(order_saved=True))
        copy_guard.validate_order_claims('تحبين أضيفه ويا الطلب؟', {})

    def test_booking_failed_does_not_queue_confirmation(self):
        def drop(scope, order, *_):
            self.db.execute('DELETE FROM orders WHERE id=?', (order['id'],))
        self.entry.runtime.orders.on_booking = drop
        with self.assertRaisesRegex(Conflict, 'order_persistence_mismatch'):
            self.buy()
        self.assertIsNone(self.db.execute('SELECT * FROM sales_v2_order_tasks').fetchone())

    def test_queued_addition_idempotent(self):
        self.assertEqual(self.buy()['action'], 'booked')
        self.extra()
        self.assertIn('انضاف', self.last()['text'])
        self.extra()
        order = self.order()
        self.assertEqual(order['total_amount'], 44000)
        items = json.loads(order['order_items'])
        self.assertEqual([i['product_id'] for i in items], ['P034', 'P039'])
        self.assertEqual(items[1]['age_months'], 72)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM sales_v2_outbox WHERE payload LIKE '%addition_receipt%'").fetchone()[0], 1)

    def test_prepared_but_unclaimed_is_rebuilt(self):
        self.buy()
        self.prepare()
        self.extra()
        payload = json.loads(self.db.execute('SELECT payload FROM menger_deliveries').fetchone()[0])
        self.assertEqual(payload['total_price'], self.order()['total_amount'])
        self.assertEqual(len(payload['items']), 2)
        self.assertIn('انضاف', self.last()['text'])

    def test_sent_addition_requires_review(self):
        self.buy()
        self.prepare(True)
        before = self.order()
        self.extra()
        self.assertIn('يحتاج تأكيد', self.last()['text'])
        self.assertNotIn('انضاف', self.last()['text'])
        self.extra()
        self.assertEqual(self.order(), before)
        self.assertTrue(order_actions.pending(self.db, self.scope.sender))
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM order_action_requests').fetchone()[0], 1)

    def test_stale_addition_never_sent(self):
        self.buy()
        self.extra()
        self.db.execute("UPDATE orders SET status='cancelled'")
        self.db.commit()
        send = Mock()
        self.assertEqual(delivery.deliver_replies(self.entry, self.scope, send, lambda _: True), ['rejected'])
        send.assert_not_called()

    def test_paused_during_addition_cannot_modify_a_saved_order(self):
        self.buy()
        before = self.order()
        self.entry.responses.allow_write = lambda _: False
        with self.assertRaisesRegex(Conflict, 'turn_superseded'):
            self.extra()
        self.assertEqual(self.order(), before)
        self.assertNotIn('انضاف', self.last()['text'])

    def test_lost_order_never_confirmed(self):
        self.buy()
        task = self.db.execute("SELECT id FROM sales_v2_order_tasks WHERE kind='confirmation'").fetchone()[0]
        self.db.execute("UPDATE orders SET sender_id='another'")
        self.db.commit()
        send = Mock()
        self.assertEqual(delivery.deliver_confirmation(self.entry.store, self.scope, task, send,
                                                      lambda _: True)['status'], 'order_changed')
        send.assert_not_called()

    def test_cancel_after_dispatch_does_not_claim_cancellation(self):
        self.buy()
        self.prepare(True)
        self.assertEqual(self.send(2, 'الغي الطلب عبالي جلد')['action'], 'human')
        self.assertEqual(self.order()['status'], 'new')
        self.assertTrue(order_actions.pending(self.db, self.scope.sender))

    def test_cancel_prepared_cancels_all_unsent_work(self):
        self.buy()
        self.prepare()
        self.assertEqual(self.send(2, 'الغي الطلب عبالي جلد')['action'], 'cancelled')
        self.assertEqual(self.order()['status'], 'cancelled')
        self.assertEqual(self.db.execute('SELECT status FROM menger_deliveries').fetchone()[0], 'cancelled')

    def test_color_hold_never_confirmed_until_resolved(self):
        result = self.buy('')
        self.assertTrue(result.get('held_for_color'), result)
        self.assertEqual(self.order()['status'], checkout.COLOR_REVIEW_STATUS)
        self.assertIsNone(self.db.execute('SELECT * FROM sales_v2_order_tasks').fetchone())
        self.assertIn('لون', self.last()['text'])
        self.assertEqual(self.send(2, 'اسود')['action'], 'booked')
        self.assertEqual(self.order()['status'], 'new')
        self.assertTrue(self.order()['color'])
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM sales_v2_order_tasks WHERE kind='confirmation'").fetchone()[0], 1)

    def test_only_accepted_color_photo_can_be_confirmed_by_yes(self):
        self.buy('')
        self.assertEqual(self.send(2, 'وين اللون النيلي')['action'], 'order_status')
        self.assertTrue(self.last().get('held_color_offer'))
        self.assertEqual(self.order()['status'], checkout.COLOR_REVIEW_STATUS)
        self.assertEqual(self.send(3, 'اوك')['action'], 'booked')
        self.assertEqual(self.order()['color'], 'نيلي')

    def test_addition_immediately_after_separate_photo(self):
        self.buy()
        self.entry.runtime.decide = lambda _: dict(intent='continue')
        self.send(2, '', media_kind='image', media_ref=['image'])
        self.send(3, 'ورايد هذا قطعة 6 سنوات')
        self.assertIn('انضاف', self.last()['text'])
        self.assertEqual(self.order()['total_amount'], 44000)

    def test_changed_item_blocks_confirmation_even_when_id_exists(self):
        self.buy()
        task = self.db.execute("SELECT id FROM sales_v2_order_tasks WHERE kind='confirmation'").fetchone()[0]
        self.db.execute("""UPDATE orders SET order_items=json_set(order_items, '$[0].color', 'اخضر')""")
        self.db.commit()
        send = Mock()
        self.assertEqual(delivery.deliver_confirmation(self.entry.store, self.scope, task, send,
                                                      lambda _: True)['status'], 'order_changed')
        send.assert_not_called()

    def test_ambiguous_age_never_adds_a_line(self):
        self.buy()
        old = self.order()
        self.extra('اريد هذا عمر 6 لو 8 سنوات؟')
        self.assertEqual(self.order(), old)
        self.assertNotIn('انضاف', self.last()['text'])

    def test_wait_for_relative_pauses_booking_even_when_details_are_complete(self):
        self.send(1, 'اريد قمصلة اسود عمر 6', ad=dict(ad_id='120252420612220095'))
        self.send(2, '07700000001 كركوك حي النصر\nحبي بس اسوف اختي توصي لبنته')
        self.assertFalse(self.db.execute('SELECT * FROM orders').fetchone())
        state = self.entry.store.snapshot(self.scope)['data']
        self.assertEqual(state['contact']['phone'], '07700000001')
        self.assertFalse(state.get('purchase_event'))

    def test_contact_does_not_authorize_partial_color_pair(self):
        # The decision stub deliberately tries to book just the available color.
        self.send(1, 'اسود مع لون ابيض لعمر ست سنوات', ad=dict(ad_id='120252420612220095'))
        self.send(2, '07700000001 كركوك حي النصر')
        self.assertFalse(self.db.execute('SELECT * FROM orders').fetchone())
        state = self.entry.store.snapshot(self.scope)['data']
        self.assertEqual(state['contact']['phone'], '07700000001')
        self.assertTrue(any(c['kind']=='palette' for c in state['conditions']))
        self.assertNotIn('تم تثبيت', self.last()['text'])
        self.assertEqual(self.send(3, 'اريد فقط اسود')['action'], 'booked')
        self.assertEqual(len(json.loads(self.order()['order_items'])), 1)

    def test_cancellation_writer_needs_the_correct_action(self):
        copy_guard.validate_fulfillment([dict(type='text', text='تم إلغاء الطلب')], dict(order_changed=True))
        with self.assertRaisesRegex(ValueError, 'reply.booking'):
            copy_guard.validate_fulfillment([dict(type='text', text='ضفت القطعة')], dict(order_changed=True))

    def test_fulfillment_name_uses_same_store_and_accepted_delivery_only(self):
        self.buy()
        self.prepare(True)
        p = next(p for p in self.products if p['product_id']=='P034')
        changed = dict(p, product_name=p['product_name'] + ' اخر قطعتين')
        self.assertEqual(menger.fulfillment_name(self.db, 'baraah-kids', changed, changed), p['product_name'])
        self.assertEqual(menger.fulfillment_name(self.db, 'default', changed, changed), changed['product_name'])
        self.db.execute("UPDATE menger_deliveries SET status='blocked'")
        self.assertEqual(menger.fulfillment_name(self.db, 'baraah-kids', changed, changed), changed['product_name'])
