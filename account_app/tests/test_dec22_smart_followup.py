"""Task 7 acceptance tests: Smart follow-ups (3-6h delay, stock/alt check, 24h window, caps) (Dec 22 spec)."""
import json
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch
from zoneinfo import ZoneInfo

from account_app import app as m
from account_app.tests import test_sales_runtime_live as live_fixtures


class SmartFollowupTests(unittest.TestCase):
    sender = live_fixtures.LiveSalesRuntimeTests.sender
    setUp = live_fixtures.LiveSalesRuntimeTests.setUp
    start_patch = live_fixtures.LiveSalesRuntimeTests.start_patch

    def _seed_conversation(self, *, hours_ago=4, product_id='P1', known_facts=None,
                           last_open_point='confirm', outgoing_after=True, staff_after=False,
                           refused=False, booked=False):
        now = datetime.now(ZoneInfo('Asia/Baghdad')).replace(microsecond=0)
        msg_time = (now - timedelta(hours=hours_ago)).isoformat()
        due_time = (now - timedelta(minutes=5)).isoformat()
        with m.app.app_context():
            db = m.get_db()
            tok = m._current_store_id.set('khuyoot')
            try:
                m.set_store_setting(db, 'followup_enabled', '1', 'khuyoot')
                m.set_store_setting(db, 'followup_contact_start_hour', '0', 'khuyoot')
                m.set_store_setting(db, 'followup_contact_end_hour', '24', 'khuyoot')
                m.get_or_create_customer(db, self.sender, 'p1', 'facebook')
                db.execute("UPDATE customers SET store_id='khuyoot', lead_score=80 WHERE sender_id=?", (self.sender,))
                text = 'لا شكراً ما أريد' if refused else 'اريد وردي عمر 5 سنوات'
                in_id = m.save_message(db, self.sender, 'incoming', 'text', text)
                db.execute('UPDATE messages SET created_at=? WHERE id=?', (msg_time, in_id))
                out_id = None
                if outgoing_after:
                    out_id = m.save_message(db, self.sender, 'outgoing', 'text', 'سعره 15 ألف، تحبين أثبتلج؟', raw_payload={'sender_type': 'ai'})
                    db.execute('UPDATE messages SET created_at=? WHERE id=?', (msg_time, out_id))
                if staff_after:
                    st_id = m.save_message(db, self.sender, 'outgoing', 'text', 'هلا حبيبتي وياج الموظفة', raw_payload={'sender_type': 'staff'})
                    db.execute('UPDATE messages SET created_at=? WHERE id=?', (msg_time, st_id))
                if booked:
                    db.execute(
                        """INSERT INTO orders(store_id, sender_id, phone, province, address, status, order_items, total_amount, created_at)
                           VALUES('khuyoot', ?, '07801234567', 'بغداد', 'الكرادة', 'new', '[]', 20000, ?)""",
                        (self.sender, msg_time),
                    )
                meta = {
                    'source': 'sales_runtime_v2',
                    'store_id': 'khuyoot',
                    'smart_followup': True,
                    'regenerate_at_send': True,
                    'product_id': product_id,
                    'incoming_id': in_id,
                    'outgoing_id': out_id,
                    'known_facts': known_facts or {'children': [{'age_months': 60}], 'colors': ['وردي']},
                    'last_open_point': last_open_point,
                }
                db.execute(
                    """INSERT INTO followups(sender_id, stage, message_text, status, scheduled_at, created_at, meta_json)
                       VALUES(?, 'selection', '', 'pending', ?, ?, ?)""",
                    (self.sender, due_time, msg_time, json.dumps(meta, ensure_ascii=False)),
                )
                db.commit()
            finally:
                m._current_store_id.reset(tok)

    def _run_followups(self, products):
        sent_messages = []
        with m.app.app_context():
            db = m.get_db()
            tok = m._current_store_id.set('khuyoot')
            try:
                with patch.object(m, 'load_active_products', return_value=products), \
                     patch.object(m, 'load_customer_products', return_value=products), \
                     patch.object(m, 'send_reply_via_manychat', side_effect=lambda sid, msg, *a, **k: sent_messages.append(msg) or True):
                    res = m.send_due_followups(db)
            finally:
                m._current_store_id.reset(tok)
        return res, sent_messages

    def test_smart_followup_uses_known_facts_when_in_stock(self):
        self._seed_conversation(hours_ago=4)
        prods = [dict(product_id='P1', store_id='khuyoot', product_name='القمصلة', stock='متوفر',
                      colors='وردي، أسود', sizes='من 3 إلى 8 سنوات', selection_mode='age', price='15000', status='active')]
        res, sent = self._run_followups(prods)
        self.assertEqual(1, res['sent'], res)
        self.assertIn('القمصلة', sent[0])
        self.assertIn('وردي', sent[0])
        self.assertIn('عمر 5', sent[0])

    def test_smart_followup_pivots_to_alternative_when_oos(self):
        self._seed_conversation(hours_ago=4)
        prods = [
            dict(product_id='P1', store_id='khuyoot', product_name='القمصلة القديمة', stock='غير متوفر',
                 colors='وردي', sizes='من 3 إلى 8 سنوات', selection_mode='age', price='15000', status='active'),
            dict(product_id='P2', store_id='khuyoot', product_name='تراك بديل', stock='متوفر',
                 colors='وردي', sizes='من 3 إلى 8 سنوات', selection_mode='age', price='14000', status='active'),
        ]
        res, sent = self._run_followups(prods)
        self.assertEqual(1, res['sent'], res)
        self.assertIn('تراك بديل', sent[0])

    def test_outside_24h_window_is_strictly_blocked(self):
        self._seed_conversation(hours_ago=25)
        prods = [dict(product_id='P1', store_id='khuyoot', product_name='القمصلة', stock='متوفر',
                      colors='وردي', sizes='من 3 إلى 8 سنوات', selection_mode='age', price='15000', status='active')]
        res, sent = self._run_followups(prods)
        self.assertEqual(0, res['sent'], res)
        self.assertEqual([], sent)

    def test_stops_on_refusal_booking_or_staff_reply_and_caps_at_2_total(self):
        prods = [dict(product_id='P1', store_id='khuyoot', product_name='القمصلة', stock='متوفر',
                      colors='وردي', sizes='من 3 إلى 8 سنوات', selection_mode='age', price='15000', status='active')]
        # 1. Refusal
        self._seed_conversation(hours_ago=4, refused=True)
        res, sent = self._run_followups(prods)
        self.assertEqual((0, []), (res['sent'], sent))

        # 2. Staff reply after bot
        self._seed_conversation(hours_ago=4, staff_after=True)
        res, sent = self._run_followups(prods)
        self.assertEqual((0, []), (res['sent'], sent))

        # 3. Booked order
        self._seed_conversation(hours_ago=4, booked=True)
        res, sent = self._run_followups(prods)
        self.assertEqual((0, []), (res['sent'], sent))

        # 4. Max 2 total per conversation
        self._seed_conversation(hours_ago=4)
        with m.app.app_context():
            db = m.get_db()
            old_ts = (datetime.now(ZoneInfo('Asia/Baghdad')) - timedelta(days=3)).isoformat()
            for i in range(2):
                db.execute(
                    "INSERT INTO followups(sender_id, stage, message_text, status, scheduled_at, sent_at, created_at, meta_json) VALUES(?, 'selection', 'old', 'sent', ?, ?, ?, '{}')",
                    (self.sender, old_ts, old_ts, old_ts),
                )
            db.commit()
        res, sent = self._run_followups(prods)
        self.assertEqual((0, []), (res['sent'], sent))


if __name__ == '__main__':
    unittest.main()
