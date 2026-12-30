"""What the host shows of the files of a Bot, against a unit that may be hostile."""
import base64
import os
import socket
import sys

import pytest

from bot_host.edge import unit_files

THREAD = 'bot-heron'


@pytest.fixture
def unit(tmp_path):
    data = tmp_path / 'home/users/default/threads' / THREAD / 'user-data'
    for name in ('outputs', 'workspace', 'uploads'):
        (data / name).mkdir(parents=True)
    return tmp_path, data


def paths(root):
    return {file['path'] for file in unit_files.listing(root, THREAD)['files']}


def content(root, path):
    return base64.b64decode(unit_files.read(root, THREAD, path)['content'])


def test_the_newest_files_of_both_folders_come_first(unit):
    root, data = unit
    for age, name in enumerate(('outputs/报告.md', 'workspace/deep/note.txt', 'outputs/old.txt')):
        (data / name).parent.mkdir(exist_ok=True)
        (data / name).write_text('x' * age)
        os.utime(data / name, (1000 - age, 1000 - age))
    (data / 'uploads/sent.txt').write_text('not written by the Bot')
    assert unit_files.listing(root, THREAD) == {'more': False, 'files': [
        {'path': 'outputs/报告.md', 'size': 0, 'modified': 1000}, {'path': 'workspace/deep/note.txt', 'size': 1, 'modified': 999},
        {'path': 'outputs/old.txt', 'size': 2, 'modified': 998}]}
    assert content(root, 'workspace/deep/note.txt') == b'x'


def test_a_bot_that_never_ran_has_no_files(tmp_path):
    for root in (tmp_path, tmp_path / 'missing'):
        assert unit_files.listing(root, THREAD) == {'files': [], 'more': False}
        with pytest.raises(unit_files.Missing):
            unit_files.read(root, THREAD, 'outputs/a')


@pytest.mark.parametrize('path', ['', 'outputs', 'outputs/', '/outputs/a', 'outputs//a', 'outputs/../../secret', 'outputs/./a', '../outputs/a',
                                  'uploads/a', 'home/a', 'outputs/.hidden', 'outputs/.git/a', 'outputs/a\0', 'outputs/\ud83d',
                                  'outputs/' + 'a/' * 8 + 'a', 'outputs/' + 'a' * 1024, 'outputs/missing', 'outputs/deep', 'outputs/a/b'])
def test_no_other_path_is_read(unit, path):
    root, data = unit
    (root / 'home/users/default/threads/secret').write_text('secret')
    (data / 'uploads/a').write_text('secret')
    (data / 'outputs/a').write_text('a file')
    (data / 'outputs/deep').mkdir()
    (data / 'outputs/.hidden').write_text('secret')
    (data / 'outputs/.git').mkdir()
    (data / 'outputs/.git/a').write_text('secret')
    with pytest.raises(unit_files.Missing):
        unit_files.read(root, THREAD, path)
    assert paths(root) == {'outputs/a'}


def test_links_and_special_files_are_neither_listed_nor_read(unit, monkeypatch):
    root, data = unit
    (root / 'secret').write_text('secret')
    (root / 'folder').mkdir()
    (root / 'folder/a').write_text('secret')
    outputs = data / 'outputs'
    (root / 'alone').write_text('secret')
    (outputs / 'soft').symlink_to(root / 'alone')
    (outputs / 'folder').symlink_to(root / 'folder')
    os.link(root / 'secret', outputs / 'hard')
    os.mkfifo(outputs / 'fifo')
    monkeypatch.chdir(outputs)  # the address of a Unix socket must be short
    with socket.socket(socket.AF_UNIX) as server:
        server.bind('socket')
        assert paths(root) == set()
        for name in ('soft', 'folder/a', 'hard', 'fifo', 'socket'):
            with pytest.raises(unit_files.Missing):
                unit_files.read(root, THREAD, 'outputs/' + name)


@pytest.mark.parametrize('planted', ['outputs', 'user-data', THREAD, 'threads', 'default', 'users', 'home'])
def test_a_link_in_place_of_any_folder_leads_nowhere(tmp_path, planted):
    real, root = tmp_path / 'real', tmp_path / 'unit'
    names = ('home', 'users', 'default', 'threads', THREAD, 'user-data', 'outputs')
    (real.joinpath(*names)).mkdir(parents=True)
    (real.joinpath(*names) / 'a').write_text('secret')
    at = names.index(planted)
    root.joinpath(*names[:at]).mkdir(parents=True)
    root.joinpath(*names[:at + 1]).symlink_to(real.joinpath(*names[:at + 1]))
    assert paths(root) == set()
    with pytest.raises(unit_files.Missing):
        unit_files.read(root, THREAD, 'outputs/a')


def test_a_folder_that_becomes_a_link_during_the_read_leads_nowhere(unit, monkeypatch):
    """The Bot swaps a folder right after its parent was opened."""
    root, data = unit
    (data / 'outputs/deep').mkdir()
    (data / 'outputs/deep/a').write_text('mine')
    (root / 'folder').mkdir()
    (root / 'folder/a').write_text('secret')
    opened = os.open

    def swapped(path, flags, *args, **kwargs):
        if path == 'deep' and not (data / 'outputs/deep').is_symlink():
            (data / 'outputs/deep').rename(data / 'outputs/other')
            (data / 'outputs/deep').symlink_to(root / 'folder')
        return opened(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, 'open', swapped)
    with pytest.raises(unit_files.Missing):
        unit_files.read(root, THREAD, 'outputs/deep/a')


def test_other_conversations_and_unclear_owners_show_nothing(unit):
    root, data = unit
    external = root / 'home/users/default/threads' / ('ext-' + '0' * 32) / 'user-data/outputs'
    external.mkdir(parents=True)
    (external / 'theirs').write_text('of another chat')
    (data / 'outputs/mine').write_text('mine')
    assert paths(root) == {'outputs/mine'}
    (root / 'home/users/other/threads' / THREAD).mkdir(parents=True)
    for work in (lambda: unit_files.listing(root, THREAD), lambda: unit_files.read(root, THREAD, 'outputs/mine')):
        with pytest.raises(RuntimeError, match='more than one user'):
            work()


def test_the_work_for_one_request_is_bounded(unit, monkeypatch):
    root, data = unit
    monkeypatch.setattr(unit_files, 'MAX_LISTED', 3)
    monkeypatch.setattr(unit_files, 'MAX_FILE', 4)
    for number in range(4):
        (data / f'outputs/{number}').write_bytes(b'x' * number)
    found = unit_files.listing(root, THREAD)
    assert len(found['files']) == 3 and found['more']
    (data / 'outputs/3').unlink()
    assert not unit_files.listing(root, THREAD)['more']
    monkeypatch.setattr(unit_files, 'MAX_LISTED', 9)
    deep = data / 'workspace' / 'd/d/d/d/d/d'
    deep.mkdir(parents=True)
    (deep / 'last').write_bytes(b'end')
    assert content(root, 'workspace/d/d/d/d/d/d/last') == b'end'
    assert 'workspace/d/d/d/d/d/d/last' in paths(root) and not unit_files.listing(root, THREAD)['more']
    (deep / 'deeper').mkdir()
    (deep / 'deeper/lost').write_text('')
    assert unit_files.listing(root, THREAD)['more'] and 'workspace/d/d/d/d/d/d/deeper/lost' not in paths(root)
    with pytest.raises(unit_files.Missing):
        unit_files.read(root, THREAD, 'workspace/d/d/d/d/d/d/deeper/lost')
    (deep / 'deeper/lost').unlink()
    (deep / 'deeper').rmdir()
    assert not unit_files.listing(root, THREAD)['more']
    monkeypatch.setattr(unit_files, 'MAX_ENTRIES', 2)
    assert unit_files.listing(root, THREAD)['more']
    (data / 'workspace/fits').write_bytes(b'1234')
    (data / 'workspace/large').write_bytes(b'12345')
    assert content(root, 'workspace/fits') == b'1234'
    with pytest.raises(unit_files.TooLarge):
        unit_files.read(root, THREAD, 'workspace/large')


@pytest.mark.skipif(sys.platform == 'win32' or os.geteuid() == 0, reason='needs a file that its owner cannot read')
def test_a_failure_of_the_disk_is_not_called_missing(unit):
    root, data = unit
    (data / 'outputs/a').write_text('a')
    (data / 'outputs/a').chmod(0)
    with pytest.raises(PermissionError):
        unit_files.read(root, THREAD, 'outputs/a')
