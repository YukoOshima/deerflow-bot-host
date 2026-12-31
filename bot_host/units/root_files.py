"""File access in a unit root. The unit can write there, so a link is never followed."""
import fcntl
import json
import os
import shutil
import stat

MAX_MARKER = 512


def exclusive(path):
    """Lock a file. A unit can replace files in its root, so a link is refused instead of followed."""
    flags = os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW | os.O_NONBLOCK
    handle = os.fdopen(os.open(path, flags, 0o600), 'a')
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        raise
    return handle


def place(path, text):
    """Write a new file in a unit root, where the unit could have planted a link."""
    path.unlink(missing_ok=True)
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600), 'w') as file:
        file.write(text)


def read_marker(path):
    """The unit and epoch that a boot marker names, or None without a marker. The unit could have written anything here."""
    try:
        source = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except (FileNotFoundError, NotADirectoryError):
        return None
    try:
        if not stat.S_ISREG(os.fstat(source).st_mode):
            raise ValueError('not a regular file')
        content = os.read(source, MAX_MARKER + 1)
    finally:
        os.close(source)
    if len(content) > MAX_MARKER:
        raise ValueError('too long')
    marker = json.loads(content.decode())
    if not isinstance(marker, dict) or not isinstance(marker.get('unit'), str) or type(marker.get('issued')) is not int:
        raise ValueError('no unit and epoch')
    return marker


def has_content(path):
    try:
        found = path.lstat()
    except (FileNotFoundError, NotADirectoryError):
        return False
    return stat.S_ISREG(found.st_mode) and found.st_size > 0


def remove_tree(root):
    """Code in a cell can take the owner's permissions off its directories. Restore them first."""
    pending = [root]
    while pending:
        path = pending.pop()
        os.chmod(path, 0o700)
        with os.scandir(path) as entries:
            pending += [entry.path for entry in entries if entry.is_dir(follow_symlinks=False)]
    shutil.rmtree(root)
