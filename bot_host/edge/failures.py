"""The ways in which a command of the host can fail, and what the answer tells the client about each."""
import sqlite3
import subprocess

from bot_host import owner
from bot_host.edge import unit_files
from bot_host.ledger.control import BotLimit, StaleProfile

COMMAND_ERRORS = (OSError, RuntimeError, ValueError, TypeError, sqlite3.Error, subprocess.SubprocessError)
REPEAT = 'The outcome is unknown: repeat the same command with the same key'


class Unsent(RuntimeError):
    """An Item request that no unit received."""


class Unavailable(RuntimeError):
    """The host could not take this command and did nothing."""


class SessionEnded(PermissionError):
    """The desk did not confirm the session of the browser that waits for an Item request."""


class UnknownBot(ValueError):
    """No live registration matches. The reason stays out of the answer."""

    def __init__(self):
        super().__init__('unknown bot')


ITEM_FAILURES = ((SessionEnded, 'session'), (PermissionError, 'owner'), (UnknownBot, 'unknown_bot'), (StaleProfile, 'stale_selection'),
                 (ValueError, 'invalid'))
FILE_FAILURES = ((UnknownBot, 'unknown_bot'), (unit_files.Missing, 'missing'), (unit_files.TooLarge, 'large'), (ValueError, 'invalid'))


def command_failure(error, desk):
    """The answer to a command that failed. A desk also learns whether the command can have changed something.

    Neither mark means that the host refused it: a ValueError, or a constraint of the ledger, which rolls back.
    """
    if isinstance(error, (PermissionError, owner.Unverified)):
        kind = {'denied': True}
    elif desk and isinstance(error, BotLimit):
        kind = {'full': True}
    elif not desk or isinstance(error, (ValueError, TypeError, sqlite3.IntegrityError)):
        kind = {}
    else:
        kind = {'unavailable': True} if isinstance(error, Unavailable) else {'unknown': True}
    return {'error': str(error), **kind}


def item_failure(error, sent):
    """What a desk may know about an Item request that failed. The text of the error is for the operator only."""
    code = next((code for kind, code in ITEM_FAILURES if isinstance(error, kind)), 'no_answer' if sent else 'unavailable')
    return {'failure': code, 'sent': sent}


def file_failure(error):
    return {'failure': next((code for kind, code in FILE_FAILURES if isinstance(error, kind)), 'unavailable')}
