"""Customer messages requested by the Menger packing screen (invoice / order prepared).

Server-to-server only: the shared key INQAA_MESSAGE_KEY authenticates Menger, and a
message goes only to an existing conversation of the kids store, once per message_id.
"""
import base64
import hashlib
import hmac
import os
import re
import time

from flask import jsonify, request

STORES = ('baraah-kids',)
MAX_TEXT = 2000
ARABIC_DIGITS = str.maketrans('٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹', '01234567890123456789')
MAX_IMAGE = 1_500_000


def save_image(folder, message_id, encoded):
    """Store the JPEG card under an unguessable name; return its public path or None."""
    if len(encoded) > MAX_IMAGE * 4 // 3:
        return None
    try:
        raw = base64.b64decode(encoded, validate=True)
    except ValueError:
        return None
    if not raw.startswith(b'\xff\xd8\xff'):
        return None
    name = hashlib.sha256(message_id.encode() + raw).hexdigest()[:40] + '.jpg'
    os.makedirs(os.path.join(folder, 'packing_cards'), exist_ok=True)
    with open(os.path.join(folder, 'packing_cards', name), 'wb') as target:
        target.write(raw)
    return '/product_image/packing_cards/' + name


def init_db(db):
    db.execute('''CREATE TABLE IF NOT EXISTS menger_customer_messages (
        message_id TEXT PRIMARY KEY, sender_id TEXT NOT NULL,
        state TEXT NOT NULL, created_at REAL NOT NULL)''')


def only_digits(text):
    """Latin digits of a message, so Arabic-digit and spaced phone numbers still match."""
    return re.sub(r'[\s\-()+]', '', str(text).translate(ARABIC_DIGITS))


def find_recipient(db, store, conversation_id, phone, external_order_id):
    """The booking's own conversation first; a phone match only when it is unambiguous."""
    def known(sender):
        return sender and db.execute('SELECT 1 FROM customers WHERE sender_id=? AND store_id=?',
                                     (sender, store)).fetchone()

    if known(conversation_id):
        return conversation_id
    if external_order_id.isdigit():
        row = db.execute("SELECT sender_id FROM orders WHERE id=? AND store_id=?",
                         (int(external_order_id), store)).fetchone()
        if row and known(row[0]):
            return row[0]
    digits = only_digits(phone)[-10:]
    if not re.fullmatch(r'\d{10}', digits):
        return ''
    senders = {row[0] for row in db.execute(
        'SELECT sender_id FROM orders WHERE store_id=? AND phone LIKE ?', (store, '%' + digits))
        if known(row[0])}
    if not senders:
        # Staff bookings made outside Inqaa: the customer usually typed the number in the chat.
        senders = {row[0] for row in db.execute(
            """SELECT sender_id, text FROM messages WHERE store_id=? AND direction='incoming'
               AND text IS NOT NULL ORDER BY id DESC LIMIT 20000""", (store,))
            if digits in only_digits(row[1]) and known(row[0])}
    return senders.pop() if len(senders) == 1 else ''


def install(module):
    @module.app.post('/api/menger/customer-message')
    def menger_customer_message():
        expected = os.environ.get('INQAA_MESSAGE_KEY', '').strip()
        sent_key = request.headers.get('X-Menger-Key', '')
        if len(expected) < 24 or not hmac.compare_digest(sent_key.encode(), expected.encode()):
            return jsonify(ok=False, error='مفتاح الربط غير صحيح'), 401
        data = request.get_json(silent=True)
        fields = ('message_id', 'text', 'store_id', 'phone', 'conversation_id', 'external_order_id')
        if not isinstance(data, dict) or not all(isinstance(data.get(k) or '', str) for k in fields):
            return jsonify(ok=False, error='بيانات غير صالحة'), 400
        value = {k: (data.get(k) or '').strip() for k in fields}
        if value['store_id'] not in STORES:
            return jsonify(ok=False, error='الرسائل متاحة لمتجر الأطفال فقط'), 403
        if not value['message_id'] or len(value['message_id']) > 100 or not 1 <= len(value['text']) <= MAX_TEXT:
            return jsonify(ok=False, error='نص الرسالة أو معرفها غير صالح'), 400
        picture = ''
        if data.get('image_base64'):
            if isinstance(data['image_base64'], str):
                picture = save_image(module.PRODUCT_IMAGE_DIR, value['message_id'], data['image_base64'])
            if not picture:
                return jsonify(ok=False, error='صورة الرسالة غير صالحة'), 400

        db = module.get_db()
        init_db(db)
        token = module._current_store_id.set(value['store_id'])
        try:
            sender = find_recipient(db, value['store_id'], value['conversation_id'], value['phone'],
                                    value['external_order_id'])
            if not sender:
                return jsonify(ok=False, error='ماكو محادثة واضحة لهذا الزبون؛ راسلوه يدوياً.'), 404
            reserved = db.execute('INSERT OR IGNORE INTO menger_customer_messages VALUES(?,?,?,?)',
                                  (value['message_id'], sender, 'sending', time.time())).rowcount
            if not reserved:
                row = db.execute('SELECT state FROM menger_customer_messages WHERE message_id=?',
                                 (value['message_id'],)).fetchone()
                if row[0] == 'sent':
                    db.commit()
                    return jsonify(ok=True, duplicate=True)
                if row[0] != 'failed':
                    db.commit()
                    return jsonify(ok=False, error='الرسالة قيد التأكد؛ راجعوا المحادثة.'), 202
                db.execute("UPDATE menger_customer_messages SET state='sending' WHERE message_id=?",
                           (value['message_id'],))
            db.commit()
            customer = db.execute("SELECT page_id, COALESCE(platform,'facebook') FROM customers WHERE sender_id=?",
                                  (sender,)).fetchone()
            channel = dict(platform=customer[1], message_tag=module.MANYCHAT_DEFAULT_MESSAGE_TAG,
                           page_id=customer[0] or '')
            text_failed = False
            if picture:
                # The picture first, the short sentence under it.
                public = module.build_public_image_url(picture)
                result = module.send_image_via_manychat_detailed(sender, public, **channel)
                if result.get('ok'):
                    module.save_message(db, sender, 'outgoing', 'image', '', public, None, None,
                                        {'manual_reply': True, 'sender_type': 'staff',
                                         'menger_message_id': value['message_id']})
                    text_result = module.send_text_via_manychat_detailed(sender, value['text'], **channel)
                    text_failed = not text_result.get('ok')
                    result = result if text_failed else text_result
            else:
                result = module.send_text_via_manychat_detailed(sender, value['text'], **channel)
            if not result.get('ok'):
                state = 'unknown' if result.get('status') in ('unconfirmed', 'transport_error') else 'failed'
                db.execute('UPDATE menger_customer_messages SET state=? WHERE message_id=?',
                           (state, value['message_id']))
                db.commit()
                return jsonify(ok=False, error='المنصة رفضت الإرسال (غالباً مر أكثر من 24 ساعة على آخر رسالة للزبون).'
                               if state == 'failed' else 'لم يتأكد وصول الرسالة؛ راجعوا المحادثة.'), \
                    409 if state == 'failed' else 202
            db.execute("UPDATE menger_customer_messages SET state='sent' WHERE message_id=?", (value['message_id'],))
            if text_failed:  # never resend the picture just because the caption failed
                db.commit()
                return jsonify(ok=True, caption_failed=True)
            meta = {'manual_reply': True, 'sender_type': 'staff', 'menger_message_id': value['message_id']}
            if result.get('provider_id'):
                meta['provider_id'] = str(result['provider_id'])
            module.save_message(db, sender, 'outgoing', 'text', value['text'], None, None, None, meta)
            db.commit()
            return jsonify(ok=True)
        finally:
            module._current_store_id.reset(token)
