"""«الكوت» is mostly the garment, sometimes the city; «بيجي» is sometimes a town. Synthetic text only."""
import unittest

from account_app import checkout, product_variants
from account_app.sales_runtime import negotiation
from account_app.tests import test_dec22_live_conversations as base


class CoatWords(unittest.TestCase):
    setUp = base.ConversationTests.setUp
    tearDown = base.ConversationTests.tearDown
    replay = base.ConversationTests.replay
    send = base.ConversationTests.send
    text = base.ConversationTests.text
    talk = base.ConversationTests.talk

    COAT = base.model('C1', 'كوت اسود سحاب', 'outerwear', 'girls', 'من 6 الى 12 سنة', 20000)
    TRACK = base.model('T1', 'تراك 3 قطع', 'sets', 'children', 'من 6 الى 14 سنة', 16000)

    def test_the_garment_is_never_an_address(self):
        for text in ('ما تريد هيجي موديل اريد يكون كوت لان شفت الكوت الي عندكم حلو', 'بس كوت لو ويا فستان',
                     'هذا الكوت النيلي', 'الكوت الي بالصورة', 'سعر الكوت مع التوصيل', 'اريد هذا الكوت الاسود', 'الكوت متوفر',
                     'الكوت شكد طوله', 'اذا أخذ اثنين كوت بيهن تخفيض', 'يجي بس الكوت', 'ثبتي على الكوت'):
            self.assertEqual({}, checkout.contact_fields(text, {}), text)
            self.assertIsNone(negotiation.destination(text), text)

    def test_the_city_is_still_the_city(self):
        for text in ('الكوت', 'اني من الكوت', 'عنوانه الكوت منطقه الدجيلي', 'الكوت حي الجهاد', 'كوت الحيدرية',
                     'اني بالكوت', 'واسط الكوت', 'الكوت العزة 07700000000', 'احجزيلي الكوت شارع النهر', 'عمر 9\nالكوت\n07700000000',
                     'اريد الكوت الاسود عنواني الكوت حي الجهاد'):
            self.assertEqual('واسط', checkout.contact_fields(text, {}).get('province'), text)
        self.assertEqual('واسط', negotiation.destination('الكوت شكد التوصيل'))

    def test_baiji_the_town_is_not_beige(self):
        self.assertEqual([], product_variants.colors('بيجي الشارع العام قرب محطة الوقود'))
        for text in ('اريد بيجي', 'لون بيجي عمر 5', 'بيجي ووردي'):
            self.assertIn('بيج', product_variants.colors(text), text)

    def test_a_coat_question_does_not_push_for_the_phone(self):
        sent = self.talk([self.COAT, self.TRACK], [
            ('', 'IMG:C1'), ('متوفر قياس 9سنوات', 'إي عيوني متوفر'), ('بس كوت لو ويا فستان', 'بس الكوت عيوني'),
            ('هذا الكوت النيلي', 'إي عيوني')])
        self.assertIn('بس الكوت', self.text(sent[2][1]))
        self.assertFalse(self.entry.store.snapshot(self.scope)['data']['contact'].get('province'))

    def test_the_price_of_the_model_in_focus_is_not_put_on_another(self):
        said = 'هاي القمصلة متوفرة بس باللون البنفسجي'
        sent = self.talk([self.COAT, self.TRACK], [('', 'IMG:C1'), ('اكو قياس 6 سنه شنو لالوان بي', said)])
        self.assertNotIn('20 ألف', self.text(sent[1][1]))


if __name__ == '__main__':
    unittest.main()
