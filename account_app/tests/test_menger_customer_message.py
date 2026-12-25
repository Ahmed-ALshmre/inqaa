"""The packing screen's invoice reaches only the right customer, once."""
import os
import unittest
from unittest.mock import patch

from account_app import app as module

KEY = 'k' * 32
SENDER = 'baraah-kids::packing-test'


class CustomerMessageTests(unittest.TestCase):
    def setUp(self):
        module.init_db()
        with module.app.app_context():
            db = module.get_db()
            db.execute('DELETE FROM customers WHERE sender_id=?', (SENDER,))
            db.execute('DELETE FROM orders WHERE sender_id=?', (SENDER,))
            db.execute('DROP TABLE IF EXISTS menger_customer_messages')
            db.execute("INSERT INTO customers(sender_id,store_id,platform) VALUES(?,'baraah-kids','instagram')", (SENDER,))
            db.execute("INSERT INTO orders(sender_id,store_id,phone) VALUES(?,'baraah-kids','07711112222')", (SENDER,))
            db.commit()
        env = patch.dict(os.environ, {'INQAA_MESSAGE_KEY': KEY})
        env.start()
        self.addCleanup(env.stop)
        self.client = module.app.test_client()

    def post(self, key=KEY, **changes):
        body = dict(message_id='order-1:invoice', text='فاتورتكم', store_id='baraah-kids',
                    phone='+9647711112222', conversation_id='', external_order_id='')
        body.update(changes)
        return self.client.post('/api/menger/customer-message', json=body, headers={'X-Menger-Key': key})

    def test_key_and_store_are_required(self):
        with patch.object(module, 'send_text_via_manychat_detailed') as send:
            self.assertEqual(self.post(key='wrong').status_code, 401)
            self.assertEqual(self.post(store_id='default').status_code, 403)
            self.assertEqual(self.post(phone='07700000000').status_code, 404)
        send.assert_not_called()

    def test_phone_match_sends_once(self):
        with patch.object(module, 'send_text_via_manychat_detailed', return_value={'ok': True}) as send:
            self.assertEqual(self.post().json, {'ok': True})
            self.assertTrue(self.post().json['duplicate'])
        send.assert_called_once()
        self.assertEqual((send.call_args.args, send.call_args.kwargs['platform']), ((SENDER, 'فاتورتكم'), 'instagram'))

    def test_picture_goes_first_then_the_sentence(self):
        order = []
        with patch.object(module, 'send_image_via_manychat_detailed',
                          side_effect=lambda *a, **k: order.append(('image', a[1])) or {'ok': True}), \
             patch.object(module, 'send_text_via_manychat_detailed',
                          side_effect=lambda *a, **k: order.append(('text', a[1])) or {'ok': True}):
            self.assertEqual(self.post(image_base64='aGVsbG8=').status_code, 400)
            self.assertEqual(self.post(image_base64='/9j/4AAQ').status_code, 200)
        self.assertEqual([kind for kind, _ in order], ['image', 'text'])
        self.assertIn('/product_image/packing_cards/', order[0][1])

    def test_number_typed_in_the_chat_finds_the_customer(self):
        with module.app.app_context():
            db = module.get_db()
            db.execute('DELETE FROM orders WHERE sender_id=?', (SENDER,))
            db.execute('DELETE FROM messages WHERE sender_id=?', (SENDER,))
            db.execute("INSERT INTO messages(sender_id,store_id,direction,message_type,text) "
                       "VALUES(?,'baraah-kids','incoming','text','رقمي ٠٧٧١ ١١١ ٢٢٢٢')", (SENDER,))
            db.commit()
        with patch.object(module, 'send_text_via_manychat_detailed', return_value={'ok': True}) as send:
            self.assertEqual(self.post().status_code, 200)
        self.assertEqual(send.call_args.args[0], SENDER)

    def test_refused_send_can_be_retried(self):
        with patch.object(module, 'send_text_via_manychat_detailed',
                          side_effect=[{'ok': False, 'status': 'rejected'}, {'ok': True}]):
            self.assertEqual(self.post(conversation_id=SENDER).status_code, 409)
            self.assertEqual(self.post(conversation_id=SENDER).status_code, 200)
