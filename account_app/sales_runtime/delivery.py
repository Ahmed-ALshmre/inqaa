"""Durable confirmation delivery; unknown outcomes require reconciliation."""
import json

from .orders import verified_order
from .store import Conflict


def _send_once(send, payload, key):
    try:
        receipt = send(payload, key)
        if isinstance(receipt, dict):
            if receipt.get('paused') is True:
                return 'paused', None
            if receipt.get('accepted') is True and receipt.get('provider_id'):
                return 'accepted', str(receipt['provider_id'])
            if receipt.get('accepted') is False:
                return 'rejected', None
    except Exception:
        # A timeout may have happened after the provider accepted the message.
        pass
    return 'unknown', None


def deliver_replies(entry, scope, send, can_send, *, record=None):
    """Drain ordered reply parts under the caller's channel lease."""
    results = []
    while can_send(scope):
        part = entry.store.claim_reply(scope)
        if part is None:
            break
        payload = part['payload']
        receipt = payload.pop('addition_receipt', None)
        expected_order = payload.pop('requires_order', None)
        if expected_order and not verified_order(entry.store.db, scope, expected_order):
            entry.store.settle_reply(scope, part['id'], 'superseded', None)
            return results + ['rejected']
        if receipt:
            order = verified_order(entry.store.db, scope, receipt['order_id'])
            if (not order or order['total'] != receipt['total'] or not any(
                    item.get('line_id') == receipt['line_id'] and item['product_id'] == receipt['product_id']
                    for item in order['items'])):
                entry.store.settle_reply(scope, part['id'], 'superseded', None)
                return results + ['rejected']
        status, provider_id = _send_once(send, payload, f'reply:{scope.key}:{part["id"]}')
        on_accepted = (lambda: record(payload, provider_id)) if record else None
        entry.store.settle_reply(scope, part['id'], 'superseded' if status == 'paused' else status,
                                 provider_id, on_accepted)
        results.append(status)
        if status != 'accepted':
            break
        if payload.get('purpose') == 'checkout_contacts':
            version = entry.store.snapshot(scope)['version']
            entry.runtime.accept_checkout_prompt(scope, f'prompt:{part["id"]}', version, part['id'])
    return results


def deliver_confirmation(store, scope, task_id, send, can_send, *, record=None, staff_override=False):
    """send(payload, stable_key) returns a channel receipt; no blind retry.

    Caller owns the per-conversation channel lease through the network call.
    can_send checks live store and conversation permissions under that lease.
    A channel receipt means provider acceptance, not customer read/delivery.
    """
    if not can_send(scope):
        return dict(status='paused')
    with store.transaction():
        row = store.db.execute('''SELECT order_id,payload,status FROM sales_v2_order_tasks
            WHERE scope=? AND id=? AND kind='confirmation' ''', (scope.key, task_id)).fetchone()
        if not row:
            raise Conflict('confirmation_not_in_scope')
        if row[2] != 'queued':
            return dict(status=row[2])
        if not staff_override and store.snapshot(scope)['data']['control_mode'] != 'active':
            return dict(status='paused')
        if not verified_order(store.db, scope, row[0]):
            return dict(status='order_changed')
        store.db.execute("UPDATE sales_v2_order_tasks SET status='sending' WHERE id=?", (task_id,))
    payload = json.loads(row[1])
    status, provider_id = _send_once(send, payload, f'order:{scope.key}:{row[0]}:confirmation')
    with store.transaction():
        store.db.execute("UPDATE sales_v2_order_tasks SET status=?,provider_id=? WHERE id=? AND scope=? AND status='sending'",
                         ('queued' if status == 'paused' else status, provider_id, task_id, scope.key))
        if status == 'accepted' and record:
            record(payload, provider_id, order_id=row[0])
    return dict(status=status)


def recover_confirmations(store):
    """Exclusive worker startup only; never resend an interrupted network call."""
    with store.transaction():
        store.db.execute("UPDATE sales_v2_order_tasks SET status='unknown' WHERE kind='confirmation' AND status='sending'")
