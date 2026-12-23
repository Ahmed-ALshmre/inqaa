"""After an AI outage the bot answers the customers it left waiting, once, by itself."""
import json
import unittest
from datetime import datetime, timedelta
from unittest.mock import Mock, patch

from account_app import app as m, outage_recovery
from account_app.tests import test_sales_runtime_live as live_fixtures

NOON = datetime.now(m.sales_intelligence.BAGHDAD).replace(hour=12)


class OutageRecoveryTests(unittest.TestCase):
    base = live_fixtures.LiveSalesRuntimeTests
    sender, phone, address = base.sender, base.phone, base.address
    setUp, post, start_patch, incoming, work = base.setUp, base.post, base.start_patch, base.incoming, base.work
    model_response = staticmethod(base.model_response)

    def outage(self, replies=None):
        """One question while the service refuses: retry, then «ثواني وأرجعلج»."""
        m.ai_transport.reset_billing_cooldown()
        denied = self.model_response(None, status=402)
        answers = iter(replies or ())
        with patch.object(m.ai_transport, 'post', side_effect=lambda *a, **k: next(answers, denied)):
            self.incoming(100, 'احتارت يا واحد انسب للدوام')
            for _ in range(3):
                self.work()
        with m.app.app_context():
            pending = m.get_db().execute("SELECT reason FROM human_reviews WHERE status='pending'").fetchall()
        self.assertEqual([True], [r[0].startswith(outage_recovery.REASON) for r in pending])
        self.transport.reset_mock()

    def tick(self, back=True, now=NOON):
        with m.app.app_context(), patch.object(outage_recovery, 'service_is_back', return_value=back):
            token = m._current_store_id.set('khuyoot')
            try:
                return outage_recovery.tick(m, m.get_db(), 'khuyoot', now)
            finally:
                m._current_store_id.reset(token)

    def answer(self):
        plan = self.model_response(dict(intent='continue', changes=[], contact={}))
        words = self.model_response({'parts': [{'type': 'text', 'text': 'القماش مريح عيوني، يا قياس تحبين؟'}]})
        def reply(*args, **kwargs):
            return words if 'parts' in json.dumps(kwargs['json'].get('response_format') or {}) else plan
        with patch.object(m.ai_transport, 'post', side_effect=reply):
            return self.work()

    def sent(self):
        return [part.get('text') for call in self.transport.call_args_list for part in call.args[2]]

    def pending(self):
        with m.app.app_context():
            return m.get_db().execute("SELECT COUNT(*) FROM human_reviews WHERE status='pending'").fetchone()[0]

    def test_waiting_customer_is_answered_once_when_the_service_is_back(self):
        self.outage()
        self.assertEqual(0, self.tick(back=False))
        self.assertEqual(1, self.tick())
        self.assertEqual(0, self.tick(), 'already queued')
        kind, result = self.answer()
        self.assertEqual('resume', kind)
        self.assertTrue(result.get('deliveries'), result)
        self.assertEqual(1, len(self.sent()), self.sent())
        self.assertEqual(0, self.tick())
        self.assertEqual(0, self.pending(), 'the outage note is closed')
        with m.app.app_context():
            self.assertTrue(m.is_customer_ai_enabled(m.get_db(), self.sender))

    def test_turn_that_failed_while_writing_is_answered_too(self):
        self.outage([self.model_response(dict(intent='continue', changes=[], contact={}))])
        self.assertEqual(1, self.tick())
        self.answer()
        self.assertEqual(1, len(self.sent()), self.sent())

    def test_two_attempts_at_most(self):
        self.outage()
        denied = self.model_response(None, status=402)
        for expected in (1, 1, 0):
            self.assertEqual(expected, self.tick())
            m.ai_transport.reset_billing_cooldown()
            with patch.object(m.ai_transport, 'post', return_value=denied):
                for _ in range(3):
                    self.work()

    def test_staff_cases_night_and_old_messages_are_left_alone(self):
        self.outage()
        self.assertEqual(0, self.tick(now=NOON.replace(hour=3)))
        self.assertEqual(0, self.tick(now=NOON + timedelta(days=2)))
        with m.app.app_context():
            db = m.get_db()
            m.create_human_review(db, dict(sender_id=self.sender, store_id='khuyoot', text='-'), 'خدمة مطلوبة: order_tracking',
                                  notify_telegram=False)
        self.assertEqual(0, self.tick())

    def test_paused_conversation_is_left_alone(self):
        self.outage()
        with m.app.app_context():
            m.set_customer_ai_enabled(m.get_db(), self.sender, False, reason='manual')
        self.assertEqual(0, self.tick())

    def test_message_arriving_during_the_failure_keeps_its_own_job(self):
        m.ai_transport.reset_billing_cooldown()
        denied = self.model_response(None, status=402)
        arrived = []
        def refuse(*args, **kwargs):
            if not arrived:
                arrived.append(self.incoming(101, 'طويل'))
            return denied
        with patch.object(m.ai_transport, 'post', side_effect=refuse):
            self.incoming(100, 'احتارت يا واحد انسب للدوام')
            self.assertEqual('conversation_changed', self.work()[1]['reason'])
        with m.app.app_context():
            jobs = m.get_db().execute("SELECT payload FROM ai_jobs WHERE status='queued'").fetchall()
        self.assertEqual(1, len(jobs))
        self.assertNotIn('retry_attempt', json.loads(jobs[0][0]))
        self.answer()
        self.assertEqual(1, len(self.sent()), self.sent())

    def test_lost_retry_without_a_note_is_recovered(self):
        self.outage()
        with m.app.app_context():
            db = m.get_db()
            db.execute('DELETE FROM human_reviews')
            db.commit()
        # NOON may be before "now"; the window only needs to contain the job.
        self.assertEqual(1, self.tick())
        self.assertEqual(0, self.tick())

    def test_probe_reads_the_status(self):
        with m.app.app_context():
            for status, back in ((200, True), (402, False), (503, False)):
                with patch.object(m.ai_transport, 'post', return_value=Mock(status_code=status)):
                    self.assertEqual(back, outage_recovery.service_is_back(m, m.get_db()))
            with patch.object(m.ai_transport, 'post', side_effect=m.requests.Timeout()):
                self.assertFalse(outage_recovery.service_is_back(m, m.get_db()))


if __name__ == '__main__':
    unittest.main()
