"""Run a module of this package as a process of its own: process.py MODULE [ARGUMENT ...]

The module finds the package wherever the caller works. PYTHONPATH would do that too, but every later child would inherit it.
"""
import runpy
import sys
from pathlib import Path


def command(module, *arguments):
    return [sys.executable, __file__, module, *arguments]


if __name__ == '__main__':
    sys.path[0] = str(Path(__file__).resolve().parent.parent)
    del sys.argv[0]
    runpy.run_module(sys.argv[0], run_name='__main__', alter_sys=True)
