"""The questions window: known facts are filled, misread sentences disappear, and fit cards say what is missing."""
import sqlite3
import unittest

from account_app import product_questions as questions
from account_app import sales_answers

NOW = '2026-12-29T15:00:00+03:00'


def product(store='baraah-kids', pid='P038', name='فستان كروهات', **extra):
    return dict(dict(store_id=store, product_id=pid, product_name=name, price='12000', status='active', stock='متوفر',
                     fabric='تركي', colors='اسود', sizes='من 2 الى 6 سنوات'), **extra)


class ProductQuestionReview(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        self.addCleanup(self.db.close)
        questions.init(self.db)

    def ask(self, item, topic, text):
        questions.capture(self.db, item['store_id'], 'c1', item, text, [topic], None, NOW)

    def shown(self, *products):
        rows = [dict(r) for r in self.db.execute("SELECT * FROM product_questions WHERE status='pending'")]
        return questions.dashboard_questions(self.db, rows, list(products))

    def test_misread_sentences_are_not_product_questions(self):
        for topic, text in (('width', 'السعر بعد العرض شكد'), ('wholesale', 'شتو الالوان دزينه صوره'),
                            ('length', 'شلون اضبط القياس هوه طوله ١٣٢ ووزنه ٣٢')):
            self.assertNotIn(topic, sales_answers.topics(text), text)
            self.ask(product(), topic, text)
        self.ask(product(), 'length', 'الطول البجامه شبرين ونصف')
        self.assertEqual([], self.shown(product()))

    def test_real_questions_still_reach_staff(self):
        for topic, text in (('width', 'العرض شكد'), ('width', 'عرضه شكد'), ('wholesale', 'شكد سعر الدرزن'),
                            ('wholesale', 'دزينه شكد'), ('length', 'اريد اعرف كم شبر الطول'), ('length', 'شكد طوله')):
            self.assertIn(topic, sales_answers.topics(text), text)
        self.ask(product(), 'length', 'اريد اعرف كم شبر الطول')
        self.ask(product(), 'wholesale', 'شكد سعر الدرزن')
        self.assertEqual({'length', 'wholesale'}, {row['topic'] for row in self.shown(product())})

    def test_fit_card_asks_about_the_cut_not_the_age(self):
        self.ask(product(), 'fit', 'عمر 7 سنوات')
        card, = self.shown(product())
        self.assertIn('هل قالب الموديل', card['question'])
        self.assertIn('عمر 7 سنوات', card['question'])
        self.assertEqual([], self.shown(product(fit_guidance='قالبه مضبوط')))

    def test_confirmed_fact_closes_waiting_card_once_and_reaches_the_bot(self):
        self.ask(product(), 'length', 'اريد اعرف كم شبر الطول')
        self.ask(product(), 'lining', 'هل هو مبطن؟')
        questions.seed_owner_facts(self.db, [product()], NOW)
        self.assertEqual(['lining'], [row['topic'] for row in self.shown(product())])
        known, = questions.apply(self.db, 'baraah-kids', [product()])
        self.assertEqual(1, known['measurements'].count('يوصل للركبة'))
        self.assertEqual(1, known['faq'].count('يوصل للركبة'))
        self.ask(product(), 'length', 'شكد طوله بالسانتيم؟')
        questions.seed_owner_facts(self.db, [product()], NOW)
        self.assertIn('length', [row['topic'] for row in self.shown(product())], 'a new question is not swallowed')

    def test_facts_do_not_attach_to_a_renamed_product(self):
        questions.seed_owner_facts(self.db, [product(name='موديل ثاني')], NOW)
        self.assertEqual(0, self.db.execute('SELECT COUNT(*) FROM product_questions').fetchone()[0])


if __name__ == '__main__':
    unittest.main()
