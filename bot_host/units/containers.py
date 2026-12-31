"""The Docker command line, and removals that count only what Docker still lists."""
import subprocess
import time


def docker(*args, check=True, timeout=60):
    done = subprocess.run(['docker', *args], text=True, capture_output=True, timeout=timeout, check=False)
    if check and done.returncode:
        raise RuntimeError(f'docker {args[0]}: {done.stderr.strip()[:300]}')
    return done.stdout.strip()


def until_absent(listing, remove, timeout):
    """Docker reports an error for a removal that already runs, so only the listing counts."""
    deadline = time.monotonic() + timeout
    while ids := docker(*listing).split():
        if time.monotonic() > deadline:
            raise RuntimeError(f'docker {listing[0]}: {ids} remain')
        remove(ids)
        time.sleep(.1)


def remove_containers(label, timeout=30):
    until_absent(('ps', '-aq', '--filter', 'label=' + label), lambda ids: docker('rm', '-f', *ids, check=False), timeout)


def remove_networks(label, timeout=30):
    def remove(ids):
        for network in ids:
            attached = docker('network', 'inspect', '-f', '{{range $id, $_ := .Containers}}{{$id}} {{end}}', network, check=False)
            for endpoint in attached.split():
                docker('network', 'disconnect', '-f', network, endpoint, check=False)
            docker('network', 'rm', network, check=False)

    until_absent(('network', 'ls', '-q', '--filter', 'label=' + label), remove, timeout)
