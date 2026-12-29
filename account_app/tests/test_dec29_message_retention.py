"""Only the last 30 days of messages stay, and only after the owner asks for it."""
import json
import threading
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from account_app import app as m
from account_app import message_retention as retention
from account_app.staff_access import required_permission
from account_app.tests import test_close_human_attention as fixtures

NOW = datetime(2026, 12, 29, 14, 0, tzinfo=m.BAGHDAD_TZ)


class MessageRetention(unittest.TestCase):
    def setUp(self):
        fixtures.CloseHumanAttentionTests.setUp(self)
        self.media = Path(self.temp.name) / 'incoming'
        self.media.mkdir()
        p = patch.object(m, 'INCOMING_MEDIA_DIR', str(self.media)); p.start(); self.addCleanup(p.stop)
        self.db.execute('DELETE FROM messages')
        self.db.commit()

    def tearDown(self):
        fixtures.CloseHumanAttentionTests.tearDown(self)

    def add(self, days, text, name='', now=NOW):
        media = json.dumps([dict(type='image', local_file=name)]) if name else None
        if name:
            (self.media / name).write_bytes(b'x')
        row = self.db.execute("INSERT INTO messages(sender_id,direction,text,media_json,created_at) VALUES('c1','incoming',?,?,?)",
                              (text, media, (now - timedelta(days=days)).isoformat())).lastrowid
        self.db.execute("INSERT INTO conversation_memory(sender_id,role,content,timestamp) VALUES('c1','user',?,?)",
                        (text, (now - timedelta(days=days)).strftime('%Y-%m-%d %H:%M:%S')))
        self.db.commit()
        return row

    def texts(self, table='messages', column='text'):
        return [r[0] for r in self.db.execute(f'SELECT {column} FROM {table} ORDER BY id')]

    def run_all(self, **kw):
        return retention.run(self.db, NOW, str(self.media), threading.Lock(), **kw)

    def test_old_messages_and_files_go_but_recent_ones_and_orders_stay(self):
        old, shared = 'a' * 32 + '.jpg', 'b' * 32 + '.jpg'
        first = self.add(45, 'قديم', old)
        self.add(40, 'قديم مشترك', shared)
        self.add(30, 'حد', shared)
        self.add(1, 'جديد')
        self.db.execute("INSERT INTO messages(sender_id,direction,text,created_at) VALUES('c1','incoming','بلا تاريخ',NULL)")
        self.db.execute("INSERT INTO orders(sender_id,product_name,created_at) VALUES('c1','تراك','2026-10-01')")
        self.db.execute("INSERT INTO verified_image_memory(store_id,fingerprint,product_id,product_signature,source,source_message_id) "
                        "VALUES('default','f','P001','s','staff',?)", (first,))
        self.db.commit()
        orders, customers = (self.db.execute(f'SELECT COUNT(*) FROM {t}').fetchone()[0] for t in ('orders', 'customers'))
        self.assertEqual((2, 3), tuple(retention.preview(self.db, NOW)[k] for k in ('messages', 'kept')))
        report = self.run_all()
        self.assertEqual((2, True), (report['messages'], report['finished']))
        self.assertEqual(['حد', 'جديد', 'بلا تاريخ'], self.texts())
        self.assertEqual(['حد', 'جديد'], self.texts('conversation_memory', 'content'))
        self.assertEqual([shared], [p.name for p in self.media.iterdir()])
        self.assertEqual((orders, customers, 1), tuple(self.db.execute(f'SELECT COUNT(*) FROM {t}').fetchone()[0]
                                                       for t in ('orders', 'customers', 'verified_image_memory')))
        self.assertEqual(0, self.run_all()['rows'])

    def test_work_is_split_and_continues(self):
        for day in range(40, 45):
            self.add(day, str(day))
        self.assertEqual((0, False), tuple(self.run_all(seconds=0)[k] for k in ('messages', 'finished')))
        with patch.object(retention, 'BATCH', 2):
            self.assertEqual((5, True), tuple(self.run_all()[k] for k in ('messages', 'finished')))

    def test_runtime_events_keep_cart_facts_and_the_newest_turn(self):
        from account_app.sales_runtime.store import Store
        Store(self.db).migrate()
        old = (NOW - timedelta(days=50)).timestamp()
        for i in range(1, 5):
            self.db.execute("INSERT INTO sales_v2_events VALUES(?,'s',?,'message','customer',?,?,'{}','d')", (i, str(i), old, old))
        self.db.execute("INSERT INTO sales_v2_evidence(scope,event_id,target,field,value,state_version) VALUES('s',2,'t','age','5',1)")
        self.db.commit()
        self.run_all()
        self.assertEqual([2, 4], self.texts('sales_v2_events', 'id'))

    def test_nothing_is_deleted_until_the_owner_turns_it_on(self):
        self.add(60, 'قديم')
        tick = lambda: retention.tick(self.db, NOW, str(self.media), threading.Lock(), m.get_setting, m.set_setting)
        self.assertIsNone(tick())
        self.assertEqual(['قديم'], self.texts())
        m.set_setting(self.db, retention.SETTING, '1')
        self.assertEqual(1, tick()['messages'])
        self.assertIsNone(tick(), 'one full pass a day')

    def test_owner_api_needs_a_preview_first(self):
        self.assertEqual('owner', required_permission('/api/maintenance/messages/delete', 'POST'))
        now = datetime.now(m.BAGHDAD_TZ)
        self.add(40, 'قديم', now=now); self.add(2, 'جديد', now=now)
        call = lambda action, **data: self.client.post('/api/maintenance/messages/' + action, json=data)
        self.assertEqual(409, call('delete').status_code)
        self.assertEqual(409, call('daily', enabled=True).status_code)
        seen = call('preview').json
        self.assertEqual((1, 1, False), (seen['messages'], seen['kept'], seen['daily']))
        self.assertEqual(2, len(self.texts()))
        self.assertEqual(400, call('other', confirm=seen['before']).status_code)
        self.assertEqual((1, True), tuple(call('delete', confirm=seen['before']).json[k] for k in ('messages', 'finished')))
        self.assertEqual(['جديد'], self.texts())
        self.assertTrue(call('daily', confirm=seen['before'], enabled=True).json['daily'])
        self.assertTrue(call('preview').json['daily'])


if __name__ == '__main__':
    unittest.main()
