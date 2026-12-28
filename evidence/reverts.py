"""Undo one change of the boot fence and the stop path at a time, and run the offline tests.

Run from the repository root: .venv/bin/python evidence/reverts.py
Every line must say KILLED: a test fails without that change. Each file is restored after its run.
"""
import os
import subprocess
import sys
from pathlib import Path

BOOT_CHECK = """            if not db.execute('SELECT 1 FROM bots WHERE bot=? AND boot=?', (bot, boot)).fetchone():
                return 'rejected', {'detail': 'not the current boot'}
"""
UNKNOWN_BOT = """        if unit.boot is None:
            raise ValueError('unknown bot')
"""
BOOT_ERROR = """        except sqlite3.Error as error:  # the stop of a unit goes on; its key is gone already
            print(f'sentinel: {root.name}: boot not ended: {error}', flush=True)
"""
SHORT_BODY = """            if len(body) != length:  # the unit ended or was stopped in the request; a shorter body can still be JSON
                return self.refuse(400, 'incomplete request')
"""
KEY_FIRST = """        if self.sentinel:
            self.sentinel.revoke(self.root)  # first: this boot proposes no more writes, whatever the stop does
        try:
            if self.child:
"""
KEY_LAST = """        try:
            if self.child:
"""
MODEL_KEY = """        finally:
            if proxy := model_proxy.shared():
                proxy.revoke(self.root)  # after the exit, because the shutdown flush can still call the model
        if self.lease:"""
MODEL_KEY_AFTER = """        finally:
            pass
        if proxy := model_proxy.shared():
            proxy.revoke(self.root)
        if self.lease:"""
KEY_WITH_MODEL_KEY = """        finally:
            if self.sentinel:
                self.sentinel.revoke(self.root)
            if proxy := model_proxy.shared():
                proxy.revoke(self.root)
        if self.lease:"""
CELL_KEY = """        try:
            super().pause()
        finally:
            self.broker.revoke(self.root)
"""
WRITER_PROBE = """            with exclusive(self.root / '.writer'):
                pass
"""
REVERTS = [
    ('prepare does not compare the boot', 'control.py', BOOT_CHECK, ''),
    ('end_boot changes nothing', 'control.py', "            db.execute('UPDATE bots SET boot=NULL WHERE bot=?', (bot,))", '            pass'),
    ('a host start keeps the boots of the host before it', 'control.py', "        self.db.execute('UPDATE bots SET boot=NULL')\n", ''),
    ('the boot ID is a constant', 'control.py', '        boot = secrets.token_hex(8)\n', "        boot = 'same'\n"),
    ('a unit of an unknown Bot gets a key', 'sentinel.py', UNKNOWN_BOT, ''),
    ('revoke leaves the boot admitted', 'sentinel.py', '            self.store.end_boot(root.name)', '            pass'),
    ('a failed end of the boot ends the stop', 'sentinel.py', BOOT_ERROR, '        finally:\n            pass\n'),
    ('a short body is accepted', 'sentinel.py', SHORT_BODY, ''),
    ('the key for writes ends after the stop', 'runtime.py', (KEY_FIRST, MODEL_KEY), (KEY_LAST, KEY_WITH_MODEL_KEY)),
    ('the model key survives a failed stop', 'runtime.py', MODEL_KEY, MODEL_KEY_AFTER),
    ('a Docker stop trusts the exit of the client', 'runtime.py', '        if self.name:\n            _until_absent(', '        if False:\n            _until_absent('),
    ('no check that nothing of the unit runs', 'runtime.py', '            self._gone()\n        finally:', '        finally:'),
    ('the cell key survives a failed stop', 'runtime.py', CELL_KEY, '        super().pause()\n        self.broker.revoke(self.root)\n'),
    ('attach does not probe the writer lock', 'runtime.py', WRITER_PROBE, '            pass\n'),
]

if __name__ == '__main__':
    environment = {'PYTEST_DISABLE_PLUGIN_AUTOLOAD': '1', 'PATH': os.environ['PATH']}
    survived = 0
    for label, name, old, new in REVERTS:
        path = Path(name)
        original = changed = path.read_text()
        for before, after in zip(*((old,), (new,)) if isinstance(old, str) else (old, new), strict=True):
            assert changed.count(before) == 1, label
            changed = changed.replace(before, after)
        path.write_text(changed)
        try:
            done = subprocess.run([sys.executable, '-m', 'pytest', '-q', '-x', 'test_sentinel.py', 'test_control.py', 'test_host.py'],
                                  capture_output=True, text=True, env=environment, check=False)
        finally:
            path.write_text(original)
        survived += not done.returncode
        print('KILLED  ' if done.returncode else 'SURVIVED', label, '::', done.stdout.strip().splitlines()[-1])
    sys.exit(survived)
