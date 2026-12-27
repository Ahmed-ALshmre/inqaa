"""Staff finished the sale from the Facebook app while the AI was off (26 Dec)."""
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch

from account_app import app as m
from account_app.tests import test_sales_runtime_live as live_fixtures

BOOKING = 'اريد عمر ٢ و٣ سنوات بغداد الدورة 07801234567'
THANKS = 'مشكورين عيني الله يبارك بيكم🌷'
STAFF_TEXT = 'تم تثبيت حجزج 25 ألف مع التوصيل'


class StaffClosedSaleTests(unittest.TestCase):
    sender = live_fixtures.LiveSalesRuntimeTests.sender
    phone = live_fixtures.LiveSalesRuntimeTests.phone
    address = live_fixtures.LiveSalesRuntimeTests.address
    setUp = live_fixtures.LiveSalesRuntimeTests.setUp
    post = live_fixtures.LiveSalesRuntimeTests.post
    start_patch = live_fixtures.LiveSalesRuntimeTests.start_patch
    incoming = live_fixtures.LiveSalesRuntimeTests.incoming
    work = live_fixtures.LiveSalesRuntimeTests.work

    def switch(self, on):
        with m.app.app_context():
            m.set_store_ai_enabled(m.get_db(), 'khuyoot', on)

    def age(self, hours):
        with m.app.app_context():
            db = m.get_db()
            for row in db.execute('SELECT id,created_at FROM messages WHERE sender_id=?', (self.sender,)).fetchall():
                moved = datetime.fromisoformat(row['created_at']) - timedelta(hours=hours)
                db.execute('UPDATE messages SET created_at=? WHERE id=?', (moved.isoformat(), row['id']))
            db.commit()

    def reviews(self):
        with m.app.app_context():
            return [r[0] for r in m.get_db().execute(
                "SELECT reason FROM human_reviews WHERE sender_id=? AND status='pending' ORDER BY id", (self.sender,))]

    def booked_while_off(self, hours=2, runtime=False):
        self.payload['conversation'].pop('additional_attributes', None)
        if runtime:
            self.incoming(700, 'هلو')
            with m.app.app_context():
                db = m.get_db()
                db.execute("UPDATE ai_jobs SET status='done'")
                db.commit()
        self.switch(False)
        self.incoming(701, BOOKING)
        self.work()
        self.age(hours)
        self.switch(True)

    def ask(self, mid, text):
        self.incoming(mid, text)
        with patch.object(m.ai_transport, 'post', side_effect=AssertionError('no AI call expected')):
            return self.work()[1]

    def test_thanks_after_a_staff_booking_gets_no_answer(self):
        self.booked_while_off()
        before = self.reviews()
        result = self.ask(702, THANKS)
        self.assertEqual('staff_closed_sale', result['reason'], result)
        self.assertFalse(self.transport.called)
        self.assertEqual(before, self.reviews())

    def test_thanks_in_the_new_engine_gets_no_answer(self):
        self.booked_while_off(runtime=True)
        result = self.ask(702, THANKS)
        self.assertEqual('staff_closed_sale', result['reason'], result)
        self.assertFalse(self.transport.called)

    def test_a_real_question_goes_to_staff_silently(self):
        self.booked_while_off()
        result = self.ask(702, 'اذا القياس كبير ما اريد الطلب')
        self.assertEqual('staff_closed_sale', result['reason'], result)
        self.assertTrue(result['human_review_id'])
        self.assertTrue(any('الموظف مكمّل الحجز' in reason for reason in self.reviews()))
        self.assertFalse(self.transport.called)

    def closed(self, page=()):
        from account_app import staff_sale
        with m.app.app_context(), patch.object(staff_sale, '_page_replies', return_value=list(page)):
            db = m.get_db()
            latest = m.latest_incoming_message(db, self.sender)
            return staff_sale.closed_by_staff(db, 'khuyoot', self.sender, latest['id'])

    def test_a_short_switch_off_without_staff_leaves_the_sale_to_the_bot(self):
        self.booked_while_off(hours=0)
        self.incoming(702, 'اللون الازرق')
        self.assertFalse(self.closed())
        self.assertTrue(self.closed([STAFF_TEXT]))

    def test_a_sale_staff_confirmed_days_ago_is_still_theirs(self):
        self.booked_while_off(hours=80)
        self.incoming(702, 'عيني شوكت توصلون الطلبية')
        self.assertTrue(self.closed([STAFF_TEXT]))
        self.assertFalse(self.closed(['شكد العمر؟']))  # Unconfirmed and older than three days.
        with m.app.app_context():  # One wrong bot answer does not hand the sale back to the bot.
            m.save_message(m.get_db(), self.sender, 'outgoing', 'text', 'المتوفر أحمر')
        self.incoming(703, 'ما كلتو من الاول')
        self.assertTrue(self.closed([STAFF_TEXT]))

    def test_new_number_is_not_a_staff_sale(self):
        self.booked_while_off()
        self.incoming(702, 'اريد قطعة ثانية 07801234567')
        self.assertFalse(self.closed())
        self.incoming(703, 'شكد السعر')
        self.assertFalse(self.closed())  # The new number came with the AI on.

    def test_number_given_to_the_working_bot_is_not_a_staff_sale(self):
        self.payload['conversation'].pop('additional_attributes', None)
        self.incoming(701, BOOKING)
        self.age(2)
        self.incoming(702, 'شوكت يوصل')
        self.assertFalse(self.closed())
        self.assertTrue(self.closed([STAFF_TEXT]))

    def test_our_own_saved_order_keeps_the_usual_path(self):
        self.booked_while_off()
        with m.app.app_context():
            db = m.get_db()
            db.execute('INSERT INTO orders(sender_id,store_id,created_at) VALUES(?,?,?)',
                       (self.sender, 'khuyoot', m.now_baghdad_iso()))
            db.commit()
        self.incoming(702, THANKS)
        self.assertFalse(self.closed([STAFF_TEXT]))

    def test_closing_words(self):
        from account_app.staff_sale import is_closing
        for text in (THANKS, 'الله يبارك بيكم', 'تمام حبيبتي', '🌷', 'شكرا جزيلا', 'ان شاء الله', 'تسلمين عيوني'):
            self.assertTrue(is_closing(text), text)
        for text in ('شكرا بس شوكت يوصل', 'اريد عمر سنتين', 'تمام بس غيري اللون', 'لا', '؟؟؟'):
            self.assertFalse(is_closing(text), text)


if __name__ == '__main__':
    unittest.main()
