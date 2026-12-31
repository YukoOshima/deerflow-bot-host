# DeerFlow Bots Install

This file is for coding agents. It sets up a Bot Host and the Bots page for one DeerFlow checkout on the user's Mac.

## Rules

- Never ask for the model key, and never read files with secrets: `.env`, or `secrets/` of the instance. The user types the key into the setup command.
- Do not run `deploy/quickstart` yourself. It needs a real terminal and the user's answers.
- Do not install system packages, use `sudo`, or stop a running program without the user's consent.
- Do not overwrite existing settings. All steps can be repeated.
- Never run `make setup` in a checkout that has a `config.yaml`. It writes a new file, and the Bots page and other settings are lost.
- If a step fails, stop. Say what failed and give the smallest next action.

## Part 1: prepare

1. Check the computer. If something is missing, name it and stop.
   - `uname -s` prints `Darwin`. Linux and Windows are not supported by this setup.
   - `docker info` and `docker buildx version` work.
   - `git`, `uv`, `pnpm` and `nginx` are installed, and `node --version` is 22 or newer.
2. Find the DeerFlow checkout. Ask the user if it is not clear. If there is none, clone `https://github.com/bytedance/deer-flow.git`.
   - `version` in `backend/packages/extension-api/pyproject.toml` must be 0.2.10 or newer. If it is older, ask the user before you update the checkout.
   - If `config.yaml` is missing, run `make config` in the checkout.
   - If `docker ps` shows `deer-flow-gateway`, DeerFlow runs in Docker. The Bots page does not work there. Ask the user to stop it.
3. Clone `https://github.com/YukoOshima/deerflow-bot-host.git` beside the DeerFlow checkout. If it is there already, run `git pull --ff-only` in it.
4. Check port 8787: `lsof -nP -iTCP:8787 -sTCP:LISTEN`. If another program uses it, choose a free port, such as 8790, and add `--port 8790` to the command below. If `~/bot` exists, this is an upgrade: do not add `--port`.

Then stop, and give the user this command with absolute paths. They run it in their own terminal:

```sh
/path/to/deerflow-bot-host/deploy/quickstart /path/to/deer-flow
```

Tell the user what it asks:

- The address, the name and the key of a model with an OpenAI-compatible API. It tests them with one short request.
- Whether every account of this DeerFlow may use Bots. All Bots use this one key, so the answer is no if people whom the user does not trust can register.
- A last confirmation. Before it, nothing is changed.

Ask the user to tell you when it prints `Done`.

## Part 2: start

1. `~/bot-host/current/deploy/botctl --instance ~/bot status` must show `edge` and `desk` as `running`.
2. `make extension-list` in the DeerFlow checkout must show `bots` as enabled.
3. DeerFlow must be restarted. Ask first if it is running, then run `make stop` and `make dev-daemon` in the checkout. If a port is still in use, wait half a minute and try again.
4. `curl -sSf -o /dev/null http://localhost:2026` must end without an error. The first start can take a few minutes.

## Report

Tell the user:

1. What you prepared, and what is still missing.
2. To open <http://localhost:2026>, sign in, open **Bots** in the sidebar and press **Allow Bots**. The first reply takes longer. If the user answered no above, there is no button; see [OWNER.md](OWNER.md#deploy).
3. The normal chats of DeerFlow need a model under `models:` in `config.yaml`. The Bots do not use it. It must be added by hand, not with `make setup`.
4. After a restart of the Mac: `~/bot-host/current/deploy/botctl --instance ~/bot start`.

For problems, see [this table](https://github.com/deer-flow/deerflow-extension-bots/blob/main/docs/install.md#if-something-does-not-work).
