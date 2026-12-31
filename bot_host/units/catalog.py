import json
from contextlib import ExitStack


def selected_skills(policy):
    return [skill.removeprefix('skill:') for skill in policy['skills'] if skill.startswith('skill:')]


def needs_catalog(policy):
    return policy and (policy['model'].startswith('deerflow:') or selected_skills(policy) or policy.get('mcp'))


class Catalog:
    def __init__(self, root):
        from bot_host.units.native_mcp import MCP
        from bot_host.units.native_models import Models
        from bot_host.units.native_skills import Skills

        with ExitStack() as stack:
            self.skills = Skills(root)
            self.models = Models(root)
            stack.callback(self.models.close)
            self.mcp = MCP(root)
            stack.callback(self.mcp.close)
            self.resources = stack.pop_all()

    def options(self):
        result = {}
        for name, source in [('models', self.models), ('marketplace', self.skills), ('mcp', self.mcp)]:
            try:
                if name != 'mcp':
                    result[name] = source.options()
                    continue
                result[name], incomplete = source.snapshot()
                if not incomplete:
                    continue
            except (ValueError, RuntimeError, OSError) as error:
                print(f'{name} catalog unavailable: {type(error).__name__}', flush=True)
                result[name] = []
            result.setdefault('unavailable', []).append(name)
        return result

    def resolve(self, policy):
        model = policy['model']
        if model.startswith('deerflow:') and not any(model == 'deerflow:' + item['id'] for item in self.models.options()):
            raise ValueError('unknown DeerFlow model')
        if policy.get('mcp') and not set(policy['mcp']).issubset(item['id'] for item in self.mcp.options()):
            raise ValueError('unknown MCP tool')
        skills = selected_skills(policy)
        return self.skills.resolve(skills) if skills else {}

    def admit(self, root, address, policy, env):
        instructions = self.resolve(policy)
        if instructions:
            env['BOT_SKILL_TEXT'] = json.dumps(instructions, ensure_ascii=False)
        if policy['model'].startswith('deerflow:'):
            env.update(self.models.admit(root, policy['model'].removeprefix('deerflow:'), address))
        if policy.get('mcp'):
            env.update(self.mcp.admit(root, policy['mcp'], address))

    def close(self):
        self.resources.close()
