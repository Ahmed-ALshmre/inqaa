"""A restart during a credit outage forgot the credit was gone: the first customer after it
got canned sentences, while everyone before them was waiting in silence."""
import unittest

from account_app import app as m, outage_recovery
from account_app.tests.test_dec23_outage_recovery import OutageRecoveryTests as Base


class RestartWhileCreditIsOut(unittest.TestCase):
    base, sender, phone, address = Base.base, Base.sender, Base.phone, Base.address
    for _name in ('setUp', 'post', 'start_patch', 'incoming', 'work', 'sent', 'pending', 'refused'):
        locals()[_name] = getattr(Base, _name)
    model_response = staticmethod(Base.model_response)

    def restart(self):
        m.ai_transport.reset_billing_cooldown()
        self.addCleanup(m.ai_transport.reset_billing_cooldown)
        outage_recovery._started = False
        outage_recovery._last_probe = -1000.0

    def waiting_customer(self):
        with m.app.app_context():
            db = m.get_db()
            m.create_human_review(db, dict(sender_id='khuyoot::cw-1-9', store_id='khuyoot', text='-'),
                                  outage_recovery.CREDIT_REASON, notify_telegram=False)
            db.commit()

    def test_silent_from_the_first_message(self):
        self.waiting_customer()
        self.restart()
        with self.refused():
            self.incoming(100, 'شكد التوصيل للمحافظات؟')
            self.assertEqual('ai_credit_out', self.work()[1].get('reason'))
        self.assertEqual([], self.sent())
        self.assertEqual(2, self.pending())

    def test_topped_up_before_the_restart(self):
        self.waiting_customer()
        self.restart()
        with m.app.app_context(), self.refused(200):
            self.assertFalse(outage_recovery.credit_out(m, m.get_db()))
        self.assertFalse(m.ai_transport.credit_refused())

    def test_nobody_waiting_means_no_probe(self):
        self.restart()
        with m.app.app_context(), self.refused() as post:
            self.assertFalse(outage_recovery.credit_out(m, m.get_db()))
        post.assert_not_called()


if __name__ == '__main__':
    unittest.main()
