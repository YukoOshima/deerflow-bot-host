"""The Bots page as a DeerFlow extension: one browser page, and a route that forwards a fixed list of operations to a Bot Host."""
from pathlib import Path

from deerflow_extension_api import extension
from deerflow_extension_api.plugins import BrowserAssets, PluginContribution

from deerflow_extension_bots.router import build_router


@extension(api='0.2.10', name='bots')  # DeerFlow 2.2.0 has 0.2.9, and its pages have no `requestBackend`
def install(registry, config):
    unknown = config.keys() - {'desk_url'}
    if unknown:
        raise ValueError(f'unknown settings: {sorted(unknown)}')
    router = build_router(config.get('desk_url'))
    if registry.plugin(PluginContribution(
            namespace='bots', title='Bots', description='Private Bots of a Bot Host. A trial.', enabled=True,
            frontend=BrowserAssets('bots.v1', Path(__file__).parent))) is not True:
        raise RuntimeError('this host has no full-stack plugins')
    registry.routers((router,))
