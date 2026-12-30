"""Run a module under `python -I`, which ignores PYTHONPATH: launch.py PATHS MODULE [ARGUMENT ...]"""
import os
import runpy
import sys

if __name__ == '__main__':
    paths, module, *arguments = sys.argv[1:]
    sys.path[:0] = paths.split(os.pathsep)
    sys.argv = [module, *arguments]
    runpy.run_module(module, run_name='__main__', alter_sys=True)
