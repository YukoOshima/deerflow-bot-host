# Deploy a Bot Host

This guide packages the Bot Host as a release archive and runs it on one machine for one operator. It uses its own files, environment and state. The classic DeerFlow stack is not changed and does not need to run, except in owner mode.

It follows [DeerFlow #9332](https://github.com/bytedance/deer-flow/issues/9332): SQLite only, no other service, and Sentinel "in-process with the Gateway in single-user local mode". A standalone Sentinel service, which the RFC describes for the cloud, does not exist in this repository.

## What runs

| Part | Process | Started by |
| --- | --- | --- |
| Edge | `host.py serve`: `control.db`, the ordered queue, alarms and one pump thread per Bot | `botctl start` or a service manager |
| Sentinel | A thread of the edge process, on a random loopback port. It has no start or stop of its own. | The edge |
| Unit | One native Gateway per awake Bot: a container, a process or a Pod. A sleeping Bot has none. | The edge, on demand |
| Desk | `desk.py`, optional, loopback only | `botctl`, if enabled |
| IM bridge | `im_bridge.py`, optional | `botctl`, if enabled |
| Webhook adapter | `webhook.py`, optional, loopback only | `botctl`, if enabled |

There is no command to start a unit or Sentinel. `botctl status` shows both, from what the edge reports.

## Trust boundaries

| Boundary | What it holds | What it does not hold |
| --- | --- | --- |
| Your account | The instance directory is closed to other accounts. Root is refused. | Every process of your account can read the instance and use `control.sock`, which has no login. |
| `docker` unit (default) | It sees its own volume and the read-only plugin, runs without capabilities and as your user ID, and gets no provider key. | The edge needs the Docker socket, which is equal to root on that Docker host. Outbound network access of a unit is not blocked. |
| `cells` unit | As `docker`. The tools run in separate containers. | See the limits in [REFERENCE.md](REFERENCE.md). |
| `process` unit | Nothing. It runs as your account and can read the state and secrets of every Bot. | Use it for development only. |
| `kubernetes` unit | A Pod and an exclusive volume per Bot. | You provide the namespace, network policy, storage class and access rights. |
| Desk | Listens on `127.0.0.1`. | Without owner mode it has no login. Do not publish or tunnel it. |
| Webhook adapter | Listens on `127.0.0.1` and accepts only signed requests. | It has no TLS and no rate limit. Do not publish or tunnel it. |

Secrets in `[secret_files]` reach only the edge and the `recover` tool. The desk, the bridge and the webhook adapter do not get them. A component starts with an empty environment plus `PATH`, `HOME`, locale and Docker settings, and the names in `config.toml`. Exported variables of your shell have no effect.

## Quickstart

One command sets up a Host for one DeerFlow checkout on a Mac, with Docker Bots, the desk and the [Bots page](https://github.com/deer-flow/deerflow-extension-bots). Run it in a clone of this repository; it is not in the release archive. It needs `git`, `uv` and a running Docker:

```sh
deploy/quickstart "$HOME/deer-flow"
```

- **First it only looks and asks.** It checks the computer, the checkout and the port, tries your model with one short request, and shows what it will change. Before you agree, no Host, instance or DeerFlow file is changed. The provider can charge for the test request.
- **Then it does the steps of this guide:** build, install, image, `botctl init`, settings, `check`, `activate` and `start`. The defaults are `~/bot-host` for the releases and `~/bot` for the instance; `--help` lists the options.
- **Last it changes DeerFlow.** DeerFlow's own extension manager installs the page, and the script adds the address of the desk to `config.yaml`. The manager writes the whole `plugins:` block again, so comments inside it are lost. You restart DeerFlow yourself.
- **The key** goes to `secrets/model-key` of the instance, readable by your account only. The test request sends it to the address that you gave, and to no other.
- **Run it again** after an error or to upgrade. It needs the network each time, because it asks PyPI for the newest release of the page and installs the commit of its tag from GitHub. This also replaces a newer commit that you installed before. For the newest commit use `--extension git+https://github.com/deer-flow/deerflow-extension-bots`; `@COMMIT` after it, or a local directory, pins the page. It keeps `config.toml`, the key and all Bots. For a new release it checks that release first, stops the Host, writes a [backup](#back-up-upgrade-and-roll-back) beside the instance, and starts again. Delete old backups yourself: they hold conversations.

The rest of this guide is for other setups: Kubernetes, IM, webhooks, a service manager, or a Host on its own.

## Build

You need Git. Any Python 3.12 runs the script; `uv` can provide it.

```sh
uv run --no-project --python 3.12 python -I deploy/release.py build --output dist
```

The archive holds the import closure of the entry points in `deploy/release.toml`, the listed guides with every guide they link to, and the listed assets. State, caches, `.runtime`, `.venv`, tests, local drills and raw evidence cannot get in by accident, because nothing is copied by pattern. [RESULTS.md](RESULTS.md) is included because REFERENCE.md cites it; its links to `evidence/`, and the drills in REFERENCE.md, need the repository. `cloud_acceptance.py` is included for the procedure in [CLOUD.md](CLOUD.md#acceptance-run). The build stops at a link, at an uncommitted file, at a new file in `unit/` that nobody classified, and when a release module imports a development file. `--allow-dirty` is for local tests and marks the version.

The same commit gives the same bytes. Order, times, owners and modes are fixed, and the archive is not compressed. Publish the printed `sha256` over a separate channel: the archive is not signed.

| Input | Pin |
| --- | --- |
| DeerFlow | Full commit ID in `release.toml`, checked by Git |
| Host, desk, IM bridge and webhook adapter packages | `uv.lock` of that commit, with hashes. All of them run in this one environment. |
| Feishu SDK `lark-oapi` | `requirements-im.txt`. Install stops unless `uv.lock` has exactly this version, because the bridge overrides private methods of the SDK. |
| Kubernetes and S3 clients (`--cloud`) | `deploy/requirements-cloud.lock`, with hashes, resolved against `uv.lock` |
| Python | Exact version in `release.toml` |
| Base image | Digest in `release.toml` |

Two image builds use the same inputs, but do not give the same image digest. The AIO sandbox image of `cells` is selected by tag through `CELL_IMAGE`; set it to a digest yourself.

The `requirements-*.txt` files are installed only in a source checkout made with `setup.sh`. Do not install them into a release; `requirements-im.txt` is in the archive for the version check.

## Install

```sh
tar -xOf deerflow-bot-host-VERSION.tar deploy/release.py > release.py
uv run --no-project --python 3.12 python -I release.py install deerflow-bot-host-VERSION.tar \
    --prefix "$HOME/bot-host" --sha256 PUBLISHED_SHA256
uv run --no-project --python 3.12 python -I release.py activate VERSION --prefix "$HOME/bot-host"
```

Keep `-I`: without it Python also imports modules that lie next to the script, for example in a download folder.

Install verifies every file, fetches the pinned DeerFlow commit and creates the environment in `releases/VERSION`. It needs network access to GitHub and the package index. `--deerflow-source` takes a local checkout instead. Add `--cloud` for Kubernetes. An interrupted install cannot be activated; repeat it.

For the `docker` and `cells` backends, build the Gateway image once per DeerFlow revision. It gets the tag `bot-gateway:<first 7 digits>`, which other checkouts on this machine share, so an existing tag is kept unless you pass `--replace`.

```sh
uv run --no-project --python 3.12 python -I "$HOME/bot-host/current/deploy/release.py" image
```

## Configure

```sh
botctl() { "$HOME/bot-host/current/deploy/botctl" --instance "$HOME/bot" "$@"; }
botctl init                  # --backend process for development
```

```text
config.toml   settings, mode 0600
secrets/      credential files, mode 0600
state/        control.db, control.sock, units/, im/, webhook/
log/          output of the current and the previous start
run/          locks of the running components
```

Keep the instance outside the release prefix and on a short path, because a Unix socket name is limited to 103 bytes. A field that `config.toml` leaves out has the default shown here, except `backend`, so the file of an earlier release keeps working. Unknown names are refused.

```toml
[edge]
backend = "docker"
idle_seconds = 300
owner_gateway = ""
self_enroll = false

[desk]
enabled = false
port = 8787
workspace_origin = ""

[im]
enabled = false
config = "im.json"

[webhook]
enabled = false
port = 8788

[environment]
BOT_MODEL = "model-name"
BOT_MODEL_BASE_URL = "https://provider.example/v1"

[secret_files]
BOT_MODEL_API_KEY = "secrets/model-key"
```

`[environment]` takes any setting that [REFERENCE.md](REFERENCE.md) documents, such as `BOT_TURN_TIMEOUT`, `BOT_SHUTDOWN_GRACE` or `BOT_KUBE_CONTEXT`. Names that look like credentials belong in `[secret_files]`, which maps a name to a file. Without `BOT_MODEL_API_KEY` the units use the offline fixture model, which only repeats text and runs the demo commands.

To back up Kubernetes units [at every idle stop](SNAPSHOTS.md#idle-snapshots-on-kubernetes), add these to the `BOT_KUBE_*` settings and put the AWS credentials into `[secret_files]`. It is off without the first line, and it needs an image with the DeerFlow drain API. The bucket and endpoint belong to the registrations, so set them before the first Bot:

```toml
[environment]
BOT_SNAPSHOT_ON_IDLE = "1"
BOT_SNAPSHOT_BUCKET = "bot-lab-snapshots"
BOT_SNAPSHOT_ENDPOINT = "https://s3.example.com"
BOT_SNAPSHOT_PUBLISHERS = "2"
AWS_DEFAULT_REGION = "us-east-1"
```

`BOT_SNAPSHOT_ENDPOINT` and `BOT_SNAPSHOT_PUBLISHERS` are optional. `botctl call host status` shows the `snapshot` of each Bot; `botctl status` does not.

`owner_gateway` turns on owner mode in the edge, the desk and `call recover` together, because they refuse to work in different modes. It is off by default. The desk then also needs a `workspace_origin`. Owner mode needs a new instance and an enrolled owner; [OWNER.md](OWNER.md) describes the classic Gateway, the frontend setting and the token. `self_enroll = true` lets [the owners enroll themselves](OWNER.md#let-owners-enroll-themselves). Its `host.py --root …` commands become:

```sh
botctl call host enroll-owner /private/bot-tokens/alice
botctl call host register-for ACCOUNT heron chat-1
```

The IM file and its credential files are described in [IM.md](IM.md); credential files need absolute paths. Skip the dependency step there: a release already has the packages.

Signed webhooks from programs on this machine are described in [WEBHOOK.md](WEBHOOK.md). Their signing secrets do not belong in `[secret_files]`: `botctl call webhook bind` takes the absolute path of each file, for example in `secrets/`.

`botctl check` tests the settings, the secret files, the image and the tools, and prints the warnings for this configuration. On Linux, `check`, `start` and a service refuse these settings, because containers there have no verified route to the host loopback:

| Linux | Result |
| --- | --- |
| `cells` | Refused |
| `docker` with `BOT_MODEL_API_KEY` or `BOT_DEERFLOW_ROOT` | Refused |
| `docker` with the offline model | Not refused, never run. Expect external writes to fail; `check` warns. |

This holds for every Linux machine, also with Docker Desktop or in WSL. There is no override.

## Operate

```sh
botctl start                 # returns when the edge answers
botctl status                # exit code 0: running, 1: needs attention, 3: stopped
botctl call host register heron chat-1
botctl call host send chat-1 msg-1 'hello'
botctl call host receipt heron 1
botctl call im bind telegram SENDER heron chat-1
botctl call recover inspect heron        # Kubernetes, with the edge stopped
botctl rescue-sync heron                 # vefaas_cells: start archiving stuck sandbox files and stop a blocked Bot
botctl discard-sync heron --confirm      # vefaas_cells: start dropping unsynced sandbox files and stop a blocked Bot
botctl stop
```

`call` runs the operator commands of `host.py`, `im_bridge.py`, `webhook.py` and `cloud_recovery.py` on this instance. It runs in the instance directory, so pass absolute file paths. Kubernetes recovery is described in [CLOUD.md](CLOUD.md). With an `owner_gateway`, `call recover` adds `--owner-mode` itself.

On `vefaas_cells`, `rescue-sync` and `discard-sync` unblock a Bot whose stop failed during host sync (for example, `node_modules` exceeding the sync limit, a case collision, or an unreachable sandbox data plane). Both commands return immediately and run asynchronously in the Bot's worker without blocking other Bots; use `botctl status` to confirm completion. If a recovery fails, the Bot stays `blocked` with the sandbox preserved for retry. `rescue-sync` saves the rescued files **only** in the archive tarball under the thread's `user-data/sync-rescues/` directory; they are not unpacked back into `workspace/`. `discard-sync --confirm` destroys the stuck remote sandboxes without saving unsynced files.

`status` leaves out routes, instructions and tokens; use `botctl call host status` for the full rows. For the bridge, `running` means that its process lives, not that the provider is connected. `unsettled` lists external writes that wait for a decision.

`stop` sends one SIGTERM to the webhook adapter, the bridge, the desk and then the edge, and waits. The edge stops its units in order. This can take `BOT_SHUTDOWN_GRACE` plus several minutes when Docker is slow. If `stop` gives up waiting, run it again: it waits without a second signal, because a second signal would interrupt the cleanup. Do not use SIGKILL. After a SIGKILL a unit can outlive the edge. `status` then lists it under `writers_without_edge`, and `start` refuses until it is gone. This check sees process units; for containers use `docker ps --filter label=bot.gateway`.

### Service manager

`botctl service systemd edge` and `botctl service launchd edge` print a definition for your own account, without installing it. Do the same for `desk`, `im` and `webhook` if you enabled them. The service runs the component itself in the foreground. Do not mix `botctl start` with a service.

Both definitions restart a failed edge on the same machine and state, wait long enough for the ordered stop, and signal only the main process first. A service manager has a short `PATH`: set `PATH` in `[environment]` when `docker` or `kubectl` is elsewhere. A systemd user service needs `loginctl enable-linger` to run without a login.

## Back up, upgrade and roll back

```sh
botctl stop
botctl backup "$HOME/bot-before-upgrade.tar"
uv run --no-project --python 3.12 python -I release.py activate NEW_VERSION --prefix "$HOME/bot-host"
botctl start
botctl status
```

Install the new release before you stop: a running edge keeps the files of its own release. Use the same backend as before. For `docker` and `cells`, build the image of the new release first if its DeerFlow revision changed.

The edge and the Gateways migrate their databases forward at the next start. A release from before [external conversations](REFERENCE.md#owner-and-external-conversations) refuses the migrated `control.db` at its start, and no other downgrade is tested. So a rollback needs the backup:

```sh
botctl stop
uv run --no-project --python 3.12 python -I release.py activate OLD_VERSION --prefix "$HOME/bot-host"
mv "$HOME/bot/state" "$HOME/bot/state.failed"
tar -xpf "$HOME/bot-before-upgrade.tar" -C "$HOME/bot"
botctl start
```

- The backup holds `control.db` and all volumes of one moment. Restore them together only: the generation guard refuses a mix.
- A restore forgets everything after the backup. A message or an external write from that time can happen again when its sender repeats it. Check the targets first.
- Never run the original and the restored copy at the same time.
- The archive contains conversations and the local Gateway logins in plain text, but not `secrets/`, the tokens of owners who [enrolled themselves](OWNER.md#let-owners-enroll-themselves), or per-Bot OpenViking keys (`state/ov_memory.keys.json`). After a restore, OpenViking keys are automatically re-issued from OpenViking on wake. Deleting a Bot does not remove it from backups.
- With [snapshots at idle](SNAPSHOTS.md#gaps), a restore repeats epochs that are already published. Read the gaps there first. Never use [unit recovery](SNAPSHOTS.md#put-a-missing-unit-back) on a restored state.
- On Kubernetes `backup` refuses, because the volumes are in the cluster. `botctl call recover snapshot` stores [one volume](SNAPSHOTS.md#snapshot-a-stopped-kubernetes-unit) in the bucket, without `control.db`, and is no replacement for a backup. `botctl call recover verify-restore` [checks that snapshot](SNAPSHOTS.md#check-a-snapshot-against-a-lost-kubernetes-volume) after the volume was lost, and restores nothing. `botctl call recover restore` [installs it in a new volume](SNAPSHOTS.md#restore-a-lost-kubernetes-volume). After an upgrade from a release without this command, build the cloud image again first.

To uninstall, stop the instance and delete Bots first if they have resources outside the instance. Then remove the services, the instance and the prefix.

## Limits

- One edge per instance, on one machine. There is no failover.
- On Linux only the test suite runs, in CI. No installed instance was run there: the refusals and warnings for Linux come from reading the code, and their test only simulates the platform name. The systemd definition was not run either.
- Logs of units grow without a limit until the Bot is deleted. `log/` keeps two starts for `botctl start`; under launchd it grows.
- The archive has no signature.

## Test

```sh
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 .venv/bin/python -m pytest -q tests/test_deploy.py
```

The suite is offline and uses temporary directories. With the snapshot of `setup.sh` it also runs one real Bot from two packaged releases, through a stop, a backup, an upgrade and a restore.
