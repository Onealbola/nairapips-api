"""Standard password hashing for staff; retain only a migration-time legacy read."""
import hmac
from werkzeug.security import check_password_hash, generate_password_hash


def password_matches(raw, saved):
    raw, saved = str(raw or ''), str(saved or '')
    if not raw or not saved or len(raw) > 1024:
        return False
    if saved.startswith(('scrypt:', 'pbkdf2:')):
        try:
            return check_password_hash(saved, raw)
        except (ValueError, TypeError):
            return False
    return hmac.compare_digest(raw.encode(), saved.encode())


def new_password_hash(raw):
    raw = str(raw or '')
    if not 14 <= len(raw) <= 1024:
        raise ValueError('Use a staff password with at least 14 characters.')
    return generate_password_hash(raw)
