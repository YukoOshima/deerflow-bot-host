# Bot Host for DeerFlow

Personal Bots for [DeerFlow](https://github.com/bytedance/deer-flow). A Bot keeps its memory and files, sleeps when it is idle, and wakes for your next message. DeerFlow itself is not changed.

![Create a Bot, tell it something, open a file that it wrote, let it sleep, and ask again](https://raw.githubusercontent.com/deer-flow/deerflow-extension-bots/main/docs/images/demo.gif)

This repository runs the Bots. The page in the recording is the extension [deerflow-extension-bots](https://github.com/deer-flow/deerflow-extension-bots). The setup below installs both on a Mac; for other setups see [DEPLOY.md](DEPLOY.md).

> [!WARNING]
> This is an experiment for [RFC #9332](https://github.com/bytedance/deer-flow/issues/9332). Use it on a development machine that you trust, not on a server, and not with sensitive data.

## One-Line Agent Setup

Give this sentence to Claude Code, Codex, Cursor or another coding agent on your Mac:

```text
Help me set up DeerFlow Bots by following https://raw.githubusercontent.com/YukoOshima/deerflow-bot-host/main/Install.md
```

The agent prepares everything and gives you one command to run. You type your model key there yourself, so the agent never sees it.

## Quick Start

You need a Mac with a running Docker, Git, `uv`, Node.js 22 or newer, pnpm and nginx, and the key of a model with an OpenAI-compatible API.

**1. Get DeerFlow.** If you have a checkout of `main` with a `config.yaml`, only set `DEER_FLOW` to its path.

```sh
DEER_FLOW="$HOME/deer-flow"
git clone https://github.com/bytedance/deer-flow.git "$DEER_FLOW"
make -C "$DEER_FLOW" config
```

**2. Install the Bot Host and the Bots page.** The command asks a few questions first.

```sh
git clone https://github.com/YukoOshima/deerflow-bot-host.git "$HOME/deerflow-bot-host"
"$HOME/deerflow-bot-host/deploy/quickstart" "$DEER_FLOW"
```

**3. Start DeerFlow.** The first command stops it if it is running.

```sh
make -C "$DEER_FLOW" stop
make -C "$DEER_FLOW" dev
```

Open <http://localhost:2026>, sign in, open **Bots** in the sidebar and press **Allow Bots**.

To upgrade, run this with the path of your DeerFlow, then restart DeerFlow. Your settings and Bots stay.

```sh
git -C "$HOME/deerflow-bot-host" pull --ff-only
"$HOME/deerflow-bot-host/deploy/quickstart" "$HOME/deer-flow"
```

## Good to Know

- **DeerFlow must run outside Docker**, with `make dev` or `make start`. It needs `main`; release 2.2.0 is too old.
- **All Bots use your model key.** The setup asks whether every account of this DeerFlow may use Bots. Answer no if people whom you do not trust can register. Then there is no **Allow Bots** button, and you [add each account](OWNER.md#deploy) yourself.
- **The normal chats of DeerFlow need a model of their own.** The Bots do not use it. Add it under `models:` in `config.yaml`. Do not use `make setup` for this after step 2: it writes a new `config.yaml`, and the Bots page and your other settings are lost.
- **Allow Bots lasts 90 days.** It lets the Host check your account while you are away. After that the Bots pause until you press it again.
- **After a restart of the Mac**, start the Host again: `~/bot-host/current/deploy/botctl --instance ~/bot start`. Use `status` or `stop` in the same way.
- **Something does not work?** See the [common problems](https://github.com/deer-flow/deerflow-extension-bots/blob/main/docs/install.md#if-something-does-not-work).

## Documentation

| Topic | Guide |
| --- | --- |
| Setup by hand, settings, backups, upgrades | [DEPLOY.md](DEPLOY.md) |
| Accounts and tokens | [OWNER.md](OWNER.md) |
| Every command, timers, Items, group chats, external writes, tests | [REFERENCE.md](REFERENCE.md) |
| Telegram and Feishu | [IM.md](IM.md) |
| Signed webhooks | [WEBHOOK.md](WEBHOOK.md) |
| Kubernetes | [CLOUD.md](CLOUD.md) |
| Snapshots and recovery | [SNAPSHOTS.md](SNAPSHOTS.md) |
| Test results | [RESULTS.md](RESULTS.md) |
| Setup instructions for coding agents | [Install.md](Install.md) |
