"""Isolated Flask wiring for authenticated channel events and their receipts."""
import base64
from hashlib import sha256
import threading

from .. import chatwoot, inbound_media, media, product_variants, video_frames, zernio
from .delivery import deliver_confirmation, deliver_replies, recover_confirmations
from .entrypoint import Entrypoint
from .store import Scope


def media_input(attachments):
    files = [item for item in attachments if item.get('type') != 'sticker']
    if not files:
        return ('sticker' if attachments else 'text'), None
    images = [item['payload']['url'] for item in files if item.get('type') == 'image']
    if images:
        return 'image', images
    # A video, reel or post link is looked at through its own screenshots.
    videos = [url for item in files if item.get('type') in {'video', 'file'}
              and video_frames.openable(url := (item.get('payload') or {}).get('url'))]
    return ('video', list(dict.fromkeys(videos))) if videos else ('file', None)


class ImageObserver:
    MAX_REFERENCES = 8

    def __init__(self, fetch, match, archived=None, match_album=None, extract_contact=None,
                 read_color=None):
        self.fetch = fetch
        self.match = match
        self.archived = archived
        self.match_album = match_album
        self.extract_contact = extract_contact
        self.read_color = read_color

    def __call__(self, scope, kind, references, products):
        if kind == 'video':
            return self.watch(scope, references, products)
        if kind != 'image':
            return dict(status='unsupported')
        urls = list(dict.fromkeys(references or ()))
        if not urls or len(urls) > self.MAX_REFERENCES:
            return dict(status='ambiguous')
        base = chatwoot.configuration()['chatwoot_api_url'] if scope.channel == 'chatwoot' else ''
        matches = set()
        colors = set()
        inspected = set()
        unresolved = False
        unavailable = False
        verified = {}
        album_images = []
        positions = [{} for _ in urls]
        skipped_file = False
        latest_match = None
        extracted_contact = {}
        for index, url in enumerate(urls):
            if not inbound_media.trusted_source(url, base):
                unresolved = True
                skipped_file = True
                latest_match = None
                continue
            image = self.archived(scope, url) if self.archived else ''
            if image:
                _, encoded = image.split(',', 1)
                data = base64.b64decode(encoded, validate=True)
            else:
                attachment = self.fetch(url, 'image', base)
                if not attachment or attachment[1] != 'image' or len(attachment[0]) > inbound_media.MAX_BYTES:
                    unresolved = True
                    skipped_file = True
                    latest_match = None
                    continue
                data, _, _, mime = attachment
                image = f'data:{mime};base64,{base64.b64encode(data).decode("ascii")}'
            if media.known_sticker(data):
                positions[index] = dict(sticker=True)
                continue
            fingerprint = sha256(data).digest()
            if fingerprint in inspected:
                positions[index] = verified.get(fingerprint, {})
                latest_match = positions[index].get('product_id')
                continue
            inspected.add(fingerprint)
            album_images.append(image)
            latest_match = None
            result = self.match(image, products)
            if not isinstance(result, dict) or result.get('service_error') or result.get('pending'):
                unavailable = True
                continue
            if not result.get('product_found') or not result.get('product_id'):
                contact_info = self.extract_contact(image) if self.extract_contact else None
                if isinstance(contact_info, dict) and (contact_info.get('phone') or contact_info.get('address')):
                    for k in ('phone', 'province', 'address', 'raw_text'):
                        if contact_info.get(k) and not extracted_contact.get(k):
                            extracted_contact[k] = contact_info[k]
                    positions[index] = dict(contact_image=True)
                    continue
                unresolved = True
                continue
            product_id = result['product_id']
            color = product_variants.single_color(result.get('observed_color'))
            if not color and self.read_color:
                # «اريد هذا اللون» with a plaid or two-tone piece: the match alone leaves the colour open.
                matched = next((p for p in products if p.get('product_id') == product_id), None)
                color = product_variants.single_color(self.read_color(image, matched)) if matched else ''
            matches.add(product_id)
            colors.add(color)
            latest_match = product_id
            positions[index] = verified[fingerprint] = dict(product_id=product_id, color=color,
                                                             fingerprint=fingerprint.hex())
        # Position is customer evidence. A set sorted by product ID changes "the second one".
        ordered_matches = list(dict.fromkeys(p['product_id'] for p in positions if p.get('product_id')))
        if unavailable or unresolved:
            status = 'ambiguous' if matches else 'unavailable' if unavailable else 'unknown'
            observation = dict(status=status, product_ids=ordered_matches, positions=positions)
            if extracted_contact:
                observation['contact'] = extracted_contact
            if self.match_album and not unavailable and not skipped_file and len(matches) <= 1 and 2 <= len(album_images) <= 4:
                album = self.match_album(album_images, products)
                product_id = album.get('product_id') if isinstance(album, dict) and album.get('product_found') else None
                if product_id and not matches.difference({product_id}):
                    return dict(status='matched', product_ids=[product_id], positions=positions)
            if len(matches) == 1 and latest_match:
                observation['latest_match'] = latest_match
            return observation
        if not matches:
            if extracted_contact:
                return dict(status='contact_image', product_ids=[], contact=extracted_contact, positions=positions)
            return dict(status='sticker')
        observation = dict(status='matched' if len(matches) == 1 else 'ambiguous',
                           product_ids=ordered_matches, positions=positions)
        if extracted_contact:
            observation['contact'] = extracted_contact
        if len(matches) == 2:
            observation['verified_pair'] = True
        if len(matches) > 1 and latest_match:
            observation['latest_match'] = latest_match
        if len(matches) == 1 and len(colors) == 1 and '' not in colors:
            observation['observed_color'] = next(iter(colors))
        return observation

    def watch(self, scope, references, products):
        """Recognize the product shown in the customer's latest video or link."""
        base = chatwoot.configuration()['chatwoot_api_url'] if scope.channel == 'chatwoot' else ''
        for url in list(dict.fromkeys(references or ()))[-2:][::-1]:
            shots = video_frames.pictures(url, base)
            if not shots:
                continue
            seen = video_frames.identify(shots, self.match, products, quick=True)
            if not seen['product_ids']:
                if seen['unavailable']:
                    return dict(status='unavailable')
                continue
            if len(seen['product_ids']) > 1:
                return dict(status='ambiguous', product_ids=seen['product_ids'][:4])
            result = dict(status='matched', product_ids=seen['product_ids'])
            if color := product_variants.single_color(seen['color']):
                result['observed_color'] = color
            return result
        return dict(status='unsupported')


class ChannelPreview:
    def __init__(self, entry, send, enabled):
        self.entry = entry
        self.send = send
        self.enabled = enabled
        # The isolated instance has one worker and serializes state and delivery.
        self.lease = threading.RLock()

    def receive(self, channel, store, account, sender, message_id, text, attachments, ad):
        scope = Scope(store, channel, account, sender)
        kind, reference = media_input(attachments)
        with self.lease:
            entry = self.entry()
            result = entry.receive(store_id=store, channel=channel, account_id=account,
                                   sender_id=sender, message_id=message_id, text=text,
                                   ad=ad, media_kind=kind, media_ref=reference,
                                   ai_enabled=self.enabled(scope))
            action = result['action']
            deliveries = []
            if action in {'continue', 'booked', 'cancelled', 'media_unresolved'}:
                deliveries = self.deliver(entry, scope)
            # Return only an acknowledgement to the webhook sender.
            return dict(ok=True, action=action, deliveries=deliveries)

    def deliver(self, entry, scope):
        def send(payload, key):
            return self.send(scope, dict(type='text', **payload) if 'type' not in payload else payload, key)

        task = entry.store.db.execute('''SELECT id FROM sales_v2_order_tasks
            WHERE scope=? AND kind='confirmation' AND status NOT IN ('accepted','superseded')
            ORDER BY id LIMIT 1''', (scope.key,)).fetchone()
        if task:
            result = deliver_confirmation(entry.store, scope, task[0], send, self.enabled)
            if result['status'] != 'accepted':
                return [result['status']]
            return ['accepted', *deliver_replies(entry, scope, send, self.enabled)]
        return deliver_replies(entry, scope, send, self.enabled)

    def staff_control(self, scope, action_id, mode):
        """Used by the trusted test operator, never by webhook content."""
        if mode not in {'active', 'human'}:
            raise ValueError('invalid_control_mode')
        with self.lease:
            store = self.entry().store
            event = store.append(scope, f'control:{action_id}', kind='message', actor='staff', payload={'mode': mode})
            latest = store.db.execute("SELECT MAX(id) FROM sales_v2_events WHERE scope=? AND kind<>'receipt'",
                                      (scope.key,)).fetchone()[0]
            if latest != event['id']:
                return dict(action='superseded')
            return store.set_control(scope, f'control:{event["id"]}', store.snapshot(scope)['version'],
                                     event['id'], mode)['result']


def install(module, *, products, delivery_fee, decide, writer, fetch_image, match_image, post, enabled, backup=None):
    """Explicitly opt a test application into the preview using an injected transport."""
    if not module.app.testing:
        raise ValueError('sales_preview_requires_testing_app')
    if 'sales_runtime_preview' in module.app.extensions:
        raise ValueError('sales_preview_already_installed')
    if not all(callable(callback) for callback in (fetch_image, match_image, post, enabled)):
        raise ValueError('sales_preview_requires_explicit_adapters')
    observe = ImageObserver(fetch_image, match_image)

    def entry():
        return Entrypoint(module.get_db(), products, delivery_fee, decide, media=observe, writer=writer, backup=backup)

    def send(scope, part, key):
        if scope.channel == 'chatwoot':
            result = chatwoot.send(module, scope.sender, [part], post=post)
        else:
            result = zernio.send(module, scope.sender, [part], post=post, operation_key=key)
        if result['ok'] and result.get('provider_id'):
            return dict(accepted=True, provider_id=result['provider_id'])
        # Rejections with transport uncertainty are left for reconciliation.
        if (result['status'] == 'rejected' and result['status_code'] in {400, 401, 403, 404, 422}) or result['status'] in {
                'tiktok_reply_limit', 'tiktok_reply_window_closed', 'tiktok_no_customer_message'}:
            return dict(accepted=False)
        return {}

    preview = ChannelPreview(entry, send, enabled)
    with module.app.app_context():
        initial = entry()
        initial.migrate()
        initial.store.recover()
        recover_confirmations(initial.store)
    module.app.extensions['sales_runtime_preview'] = preview
    return preview
