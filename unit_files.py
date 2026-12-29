"""Read what a Bot wrote for its owner from the directory of its local unit, without waking it.

The Bot controls every name and entry below `user-data`, and can change them during a read. So each step opens one
name below an open directory, never follows a link, and judges the file that it opened, not its name.
"""
import base64
import contextlib
import errno
import os
import stat

SHARED = ('outputs', 'workspace')
MAX_FILE = 5 * 1024 * 1024  # in base64 this fits the answer limit of the extension's route
MAX_LISTED = 200
MAX_ENTRIES = 5000
MAX_DEPTH = 8
MAX_PATH = 1024
ABSENT = (errno.ENOENT, errno.ENOTDIR, errno.ELOOP, errno.ENXIO, errno.EOPNOTSUPP)  # also a link or a socket in its place
DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


class Missing(ValueError):
    """There is no such file, or none that may be shown."""


class TooLarge(ValueError):
    pass


def shown(name):
    """Whether an entry may be listed and read. Names with a dot in front, also `.` and `..`, stay inside."""
    try:
        name.encode()
    except UnicodeEncodeError:
        return False
    return bool(name) and not name.startswith('.') and '/' not in name and '\0' not in name


def is_plain(info):
    return stat.S_ISREG(info.st_mode) and info.st_nlink == 1


@contextlib.contextmanager
def beneath(directory, *names):
    """A descriptor of the directory `names` below an open one."""
    current = os.dup(directory)
    try:
        for name in names:
            following = os.open(name, DIRECTORY, dir_fd=current)
            os.close(current)
            current = following
        yield current
    finally:
        os.close(current)


@contextlib.contextmanager
def user_data(root, thread):
    """A descriptor of the files of one thread. A unit has one user, whose name DeerFlow chooses."""
    if not shown(thread):
        raise Missing('no such thread')
    top = os.open(root, DIRECTORY)
    try:
        with beneath(top, 'home', 'users') as users:
            found = []
            for user in os.listdir(users):
                try:
                    with beneath(users, user, 'threads', thread):
                        found.append(user)
                except OSError as error:
                    if error.errno not in ABSENT:
                        raise
            if not found:
                raise FileNotFoundError(errno.ENOENT, 'no such thread')
            if len(found) > 1:
                raise RuntimeError('the thread belongs to more than one user of the unit')
            with beneath(users, found[0], 'threads', thread, 'user-data') as directory:
                yield directory
    finally:
        os.close(top)


def listing(root, thread):
    """The newest files, as `{'files': [{path, size, modified}], 'more': bool}`. `more` says that some are left out."""
    files, seen, more = [], 0, False
    try:
        with user_data(root, thread) as data:
            pending = [(name,) for name in SHARED]
            while pending:
                parents = pending.pop()
                try:
                    with beneath(data, *parents) as directory, os.scandir(directory) as entries:
                        for entry in entries:
                            seen += 1
                            if seen > MAX_ENTRIES:
                                pending, more = [], True
                                break
                            if not shown(entry.name):
                                continue
                            try:
                                info = entry.stat(follow_symlinks=False)
                            except OSError:
                                continue
                            path = (*parents, entry.name)
                            if stat.S_ISDIR(info.st_mode):
                                if len(path) < MAX_DEPTH:
                                    pending.append(path)
                                else:
                                    more = True
                            elif is_plain(info) and len('/'.join(path)) <= MAX_PATH:
                                files.append({'path': '/'.join(path), 'size': info.st_size, 'modified': info.st_mtime})
                except OSError as error:  # it is gone, or became something else
                    if error.errno not in ABSENT:
                        raise
    except OSError as error:
        if error.errno not in ABSENT:  # otherwise the Bot never ran
            raise
    files.sort(key=lambda file: (-file['modified'], file['path']))
    return {'files': files[:MAX_LISTED], 'more': more or len(files) > MAX_LISTED}


def read(root, thread, path):
    """One file, as `{path, content}` with the content in base64."""
    folder, *names = path.split('/')
    if len(path) > MAX_PATH or folder not in SHARED or not names or len(names) >= MAX_DEPTH or not all(map(shown, names)):
        raise Missing('no such file')
    try:
        with user_data(root, thread) as data, beneath(data, folder, *names[:-1]) as directory:
            # O_NONBLOCK: a FIFO without a writer must not hold this thread.
            descriptor = os.open(names[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
            try:
                if not is_plain(os.fstat(descriptor)):
                    raise Missing('not a regular file')
                with open(descriptor, 'rb', closefd=False) as file:
                    content = file.read(MAX_FILE + 1)
            finally:
                os.close(descriptor)
    except OSError as error:
        if error.errno not in ABSENT:
            raise
        raise Missing('no such file') from error
    if len(content) > MAX_FILE:
        raise TooLarge('the file is too large')
    return {'path': path, 'content': base64.b64encode(content).decode()}
