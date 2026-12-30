"""The unmodified Bot Host command line, with units whose fixture model can hold a stream open."""
from bot_host.edge import host
from drills.fixtures import ProbeRuntime

if __name__ == '__main__':
    host.BACKENDS['process'] = ProbeRuntime
    host.main()
