# Sling Platform Guide for LLMs

## Table of Contents

1. [Introduction and Overview](#1-introduction-and-overview)
2. [Authentication](#2-authentication)
3. [`sling init`](#3-sling-init)
4. [`sling platform status`](#4-sling-platform-status)
5. [`sling platform sync`](#5-sling-platform-sync)
6. [`sling platform jobs list`](#6-sling-platform-jobs-list)
7. [`sling platform jobs status`](#7-sling-platform-jobs-status)
8. [`sling platform jobs trigger`](#8-sling-platform-jobs-trigger)
9. [`sling platform jobs get`](#9-sling-platform-jobs-get)
10. [`sling platform jobs save`](#10-sling-platform-jobs-save)
11. [`sling platform jobs delete`](#11-sling-platform-jobs-delete)
12. [`sling platform jobs activate` / `deactivate`](#12-sling-platform-jobs-activate--deactivate)
13. [`sling platform executions`](#13-sling-platform-executions)
14. [`sling platform files`](#14-sling-platform-files)
15. [`sling platform connections`](#15-sling-platform-connections)
16. [Job Payload Reference](#16-job-payload-reference)
17. [Common Workflows](#17-common-workflows)
18. [Troubleshooting](#18-troubleshooting)

---

## 1. Introduction and Overview

### What is the Sling Platform?

The Sling Platform (hosted at `api.slingdata.io`, UI at `platform.slingdata.io`) is the commercial control plane for Sling. It stores projects, project files, scheduled jobs, execution history, monitors, and agents. The `sling platform ...` subcommands in the CLI let you interact with a platform project from the terminal and from scripts — without touching the UI.

### When to use the `sling platform` commands

- You have a Sling Platform project and want to push local YAML file changes up (`sync`).
- You want to script job lifecycle management (create, read, update, trigger) from CI or local automation.
- You want to inspect execution history or current job state without opening the UI.
- You want to round-trip a job's config as JSON (edit in your editor, save back).

### Core concepts

- **Project**: A workspace on the platform containing project files (YAML replications/pipelines/monitors/queries) and jobs.
- **Project token**: A scoped API token (36-character UUID) that authenticates requests for one project. Created in `Settings > API Tokens` on the platform UI.
- **Project file**: A YAML/SQL file stored in the project (e.g. `replications/hackernews.yaml`). Synced from local disk via `sling platform sync`.
- **Job**: A scheduled or triggerable definition pointing at a project file, with its own `schedules`, `streams`, `config`, `notification_settings`, etc. Job IDs have the prefix `job_`.
- **Execution**: One run of a job. Execution IDs are 27-character KSUIDs (for example `3N2QQvYAT7vxtMY94eyfeEqemtl`). They have no prefix.

### Relationship to the rest of the CLI

`sling platform` commands are **only** for interacting with the hosted platform. They have nothing to do with running data movement locally — for that use `sling run ...`. The platform commands are thin REST clients over `https://api.slingdata.io` (or a self-hosted URL if `SLING_PLATFORM_HOST` is set).

---

## 2. Authentication

All `sling platform ...` commands (except `login` and `trial`) require a project token via environment variable:

```bash
export SLING_PROJECT_TOKEN=xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
```

A common place to put this is `~/.sling/env.yaml` under the `variables:` block, or export it in your shell profile. The token scopes every request to one specific project — you do not need to pass a project ID separately.

### Sign in with `sling platform login`

`sling platform login` gets a project token with a device code and writes it in the `env:` block of `~/.sling/env.yaml`. It prints a link and a code, opens the browser, and waits until a project admin clicks **Allow**. The code expires after 10 minutes.

```bash
sling platform login                   # opens the browser
sling platform login --no-browser      # print the link only (SSH, containers)
sling platform login --project <id>    # sign in to this project
sling platform login --force           # replace a different token in env.yaml
```

- If `SLING_PROJECT_TOKEN` in the shell is already valid for the project, the command does nothing.
- A token in the shell hides the value in env.yaml.
- Without `--force`, a different token in env.yaml makes the command ask, or fail when stdin is not a terminal.
- This needs a person in a browser. An agent cannot finish it alone.

### Base URL

By default the CLI talks to `https://api.slingdata.io`. Override with:
- `SLING_PLATFORM_HOST=https://your-self-hosted.example.com` → self-hosted

### Failure modes

- Missing token → "did not provide the SLING_PROJECT_TOKEN environment variable".
- Invalid token → "invalid project token".
- Expired/revoked token → HTTP 401 from the platform, surfaced as a warning and a fatal error.

---

## 3. `sling init`

Create a `.sling.json` marker in the current directory so the CLI knows it is inside a project. Subsequent commands will be scoped to this directory tree.

```bash
sling init
```

Effects:
- Writes `.sling.json` in the current directory with `{"id":"","paths":[]}`.
- If you later edit `paths` to a list of subfolders, only those are used as the project root for `sync`.
- Idempotent: if `.sling.json` already exists anywhere up the tree, prints a message and exits without overwriting.

The `id` field is populated when `SLING_PROJECT_TOKEN` is validated — you do not need to set it manually.

---

## 4. `sling platform status`

Print a summary of the linked platform project: project ID, name, organization, owner, plus a key/value table of status details (counts of files, jobs, executions, etc.).

```bash
sling platform status
sling platform status --project <id>   # fail if the token is for a different project
sling platform status -o json          # {valid, project_id, project_name, token_source, env_file}
```

Uses `GET /project/get?type=status_details`. Token required. The table output ends with `Token source:` (process env, `env.yaml`, or `.env.sling`).

---

## 5. `sling platform sync`

Diff local project files against the platform's stored copies and push any that are new or locally newer.

```bash
sling platform sync           # prompts before pushing
sling platform sync --force   # skip the confirmation prompt
sling platform sync -f        # short form of --force
```

Flags:
- `-f, --force` — push without the Y/N prompt. Useful in CI.
- `-d, --debug` — verbose logs.

Behavior:
- Fetches the remote file list via `POST /project/file/list` and compares `updated` timestamps to local mod times.
- Files only on the remote are **not** deleted locally, and vice versa — sync is one-way push-only.
- Creating a Sling YAML file remotely (via the platform UI) will auto-create a default job for it. Creating it via sync + save is the recommended CLI path.

---

## 6. `sling platform jobs list`

Print all jobs in the project as a table (default) or JSON.

```bash
sling platform jobs list                                   # all jobs, table
sling platform jobs list --type replication               # only replication jobs
sling platform jobs list --file-name replications/x.yaml  # filter by file name
sling platform jobs list --name "Nightly"                 # filter by job name
sling platform jobs list -o json | jq '.[].id'            # JSON for scripting
```

Flags:
- `--type <t>` — filter by job type: `replication`, `pipeline`, `query`, `monitor`.
- `--file-name <f>` — filter by exact file name match.
- `--name <n>` — filter by exact job name.
- `-o, --output json|table` — output format (default: `table`).

Columns (table mode): `ID`, `Name`, `File Name`, `Type`, `Status`, `Active`, `Executed`, `Scheduled`.

---

## 7. `sling platform jobs status`

Per-job overview matching the platform home page: one row per job with the latest execution's status. Jobs with no runs in the last 60 days still appear with `-` placeholders.

```bash
sling platform jobs status
sling platform jobs status --name hacker           # substring match on job name
sling platform jobs status --id job_0vnx           # substring match on job id
sling platform jobs status -o json
```

Flags:
- `--id <s>` — substring filter on `job_id`.
- `--name <s>` — case-insensitive substring filter on job name.
- `-o, --output json|table` — output format (default: `table`).

Columns (table): `Name`, `Type`, `Active`, `Last Status`, `Last Run`. `Last Run` is a relative duration (`3h ago`, `5m ago`, `-` if never).

JSON mode returns the raw per-job records with fields: `job_id`, `job_name`, `job_type`, `file_name`, `active`, `job_status`, `exec_id`, `exec_status`, `timestamp` (unix seconds of latest exec), plus `schedules`/`timezone`/`next_run_at` when set.

Backed by `GET /project/dashboard?name=home_dashboard_job_history`; merged with `POST /project/job/list` to surface jobs that have never run.

---

## 8. `sling platform jobs trigger`

Kick off a job run. Optionally override which streams run and the mode.

```bash
sling platform jobs trigger job_0vnx9sjkjzmd95nh
sling platform jobs trigger job_0vnx9sjkjzmd95nh --wait
sling platform jobs trigger job_0vnx9sjkjzmd95nh -w
sling platform jobs trigger job_0vnx9sjkjzmd95nh --streams users,orders
sling platform jobs trigger job_0vnx9sjkjzmd95nh --full-refresh
sling platform jobs trigger job_0vnx9sjkjzmd95nh --streams u --full-refresh --wait
```

Flags:
- `-w, --wait` — poll execution status every 5 seconds until terminal (Success/Error/Stalled/Cancelled/Timed Out). Prints `rows`, `bytes`, and `duration` on completion. Exits non-zero on non-Success terminal status.
- `--streams <s1,s2,...>` — comma-separated list of streams to run. Overrides the job's configured streams for this run.
- `--full-refresh` — run with `mode: full-refresh`. Overrides the job's configured mode for this run.

The positional argument must begin with `job_` or the CLI rejects it as invalid. On start, prints `Started Job (exec_id=<exec-id>)`.

---

## 9. `sling platform jobs get`

Fetch a single job's full definition as JSON to stdout.

```bash
sling platform jobs get job_0vnx9sjkjzmd95nh
sling platform jobs get job_0vnx9sjkjzmd95nh > /tmp/job.json
sling platform jobs get job_0vnx9sjkjzmd95nh | jq '.config'
```

Output is pretty-printed JSON of the `Job` model. The shape is a round-trip — you can edit the JSON and pass it directly to `sling platform jobs save --file`.

Uses `GET /project/job/get?job_id=<id>`. The positional argument must begin with `job_`.

---

## 10. `sling platform jobs save`

Create a job (if `id` is empty/missing) or update an existing one (if `id` is present). A single command handles both. The auto-created default job (`default: true`) is not editable — omit `id` and create a new job to set a schedule.

```bash
# Create: omit id
sling platform jobs save --payload '{"name":"nightly","type":"replication","file_name":"replications/nightly.yaml","active":true,"schedules":["0 2 * * *"],"timezone":"UTC","config":{}}'

# Update from edited file
sling platform jobs get job_abc123 > /tmp/job.json
# ... edit /tmp/job.json ...
sling platform jobs save --file /tmp/job.json

# Short flags
sling platform jobs save -p '{"name":"test","type":"replication","file_name":"r.yaml","config":{}}'
sling platform jobs save -f /tmp/job.json

# Pipe from get (stdin via `-`)
sling platform jobs get job_abc123 | sling platform jobs save --file -
```

Flags (exactly one required):
- `-p, --payload <json>` — inline JSON object for the `Job`.
- `-f, --file <path>` — path to a JSON file. Use `-` to read from stdin.

Providing both or neither is an error.

### Required fields on create

At minimum: `name`, `type`, `file_name`, `config` (can be empty `{}`). `type` must be one of `replication`, `pipeline`, `query`, `monitor`.

### Response

Prints the saved `Job` JSON (including the server-assigned `id` for new jobs and the recomputed `scheduled` field if `schedules` changed).

### Plan-based restrictions

The platform enforces plan limits and will reject the save with an error:
- Free plan: cannot set `active: true`, cannot set `config.threads > 1`, cannot enable `config.retry`.
- Monitor jobs (`type: monitor`) require the Advanced plan.

### Uses

`POST /project/job/save` with body `{"job": {...}}`. The server calls `NewPrefixID("job")` to generate an ID when missing, then gorm `Save` upserts by primary key.

---

## 11. `sling platform jobs delete`

Delete a job by ID.

```bash
sling platform jobs delete job_abc123              # prompts Y/N
sling platform jobs delete job_abc123 -f            # no prompt
sling platform jobs delete job_abc123 --force       # no prompt
```

Flags:
- `-f, --force` — skip the Y/N confirmation prompt. Useful in CI.

**Needs the `jobs:write` token scope.** A project token without it receives a 403 that names the scope. The CLI surfaces whatever error the server returns — it does not pre-check.

Uses `POST /project/job/delete` with body `{"job_id": "<id>"}`.

---

## 12. `sling platform jobs activate` / `deactivate`

Turn a job's schedules on or off.

```bash
sling platform jobs activate job_abc123     # schedules fire again
sling platform jobs deactivate job_abc123   # pause: schedules stop firing
```

The positional argument must begin with `job_`. On success, prints `Job <id> is now active` (or `inactive`).

The CLI fetches the job, sets `active`, and saves the full job back (same as `jobs get` then `jobs save`). The save plan limits apply: the Free plan cannot set `active: true`.

Uses `GET /project/job/get` then `POST /project/job/save`.

---

## 13. `sling platform executions`

Manage and inspect executions.

### `executions list`

List recent executions with a job-name column, derived status, and optional time range. Newest first.

```bash
sling platform executions list                                    # default: 10 rows, table
sling platform executions list --status error --limit 5          # filter by status
sling platform executions list --job-id job_abc123 -o json       # scope to one job, JSON
sling platform executions list --since 24h                        # last 24 hours
sling platform executions list --since 7d --status success
sling platform executions list --since 2026-04-10 --until 2026-04-17
```

Flags:
- `--status <s>` — filter by status (`success|error|warning|running|queued|cancelled|stalled|skipped`). Pass-through to the server.
- `--job-id <id>` — filter to a specific job.
- `--since <t>` — start of time range. Accepts RFC3339, `YYYY-MM-DD`, or a duration (`24h`, `7d`, `90m`). Defaults to 7 days before `--until`.
- `--until <t>` — end of time range. Accepts RFC3339 or `YYYY-MM-DD`. Defaults to now.
- `--limit <n>` — max records (default 10, server-capped at 100).
- `-o, --output json|table` — output format (default `table`).

Columns (table): `Name`, `Exec ID`, `Job ID`, `Start Time`, `Rows`, `Bytes`, `Status`. Status is derived from per-state counts (Running > Queued > Stalled > Cancelled > Created > Success > Error). When the source run wasn't triggered from a saved job, `Name` falls back to the replication name or `cli-<md5>` for ad-hoc CLI runs.

### `executions status <exec-id>`

Fetch the full server-side status record for one execution as pretty-printed JSON.

```bash
sling platform executions status 3N2QQvYAT7vxtMY94eyfeEqemtl
sling platform executions status 3N2QQvYAT7vxtMY94eyfeEqemtl | jq '.status_map'
```

Uses `GET /execution/list?filters=%7B%22exec_id%22%3A%22...%22%7D`.

### `executions cancel <exec-id>`

Cancel a running execution.

```bash
sling platform executions cancel 3N2QQvYAT7vxtMY94eyfeEqemtl
```

Uses `POST /execution/cancel` with body `{"exec_id": "<id>"}`.

### `executions log <exec-id>`

Print the full log output captured during an execution. Each task/step's log is prefixed with a `=== <name> (status=...) ===` banner. The log contains ANSI color codes by default; use `--no-color` to strip them for grep/diff/save-to-file.

```bash
sling platform executions log 3CUJmxllsG8YC1kDYGzU6jYjS5X                       # all streams, colored
sling platform executions log 3CUJmxllsG8YC1kDYGzU6jYjS5X --no-color             # plain text
sling platform executions log 3CUJmxllsG8YC1kDYGzU6jYjS5X --task users           # only the "users" stream
sling platform executions log 3CUJmxllsG8YC1kDYGzU6jYjS5X --status error         # only errored tasks/steps
sling platform executions log 3CUJmxllsG8YC1kDYGzU6jYjS5X -o json > tasks.json   # raw task records
```

Flags:
- `--task <s>` — filter to a single task/stream name (replication) or step id (pipeline). Replication names are matched client-side against `stream_name`; pipeline step ids are matched server-side.
- `--status <s>` — filter tasks/steps by status (`success|error|warning|running|...`). Server-side filter.
- `--no-color` — strip ANSI color escape sequences from the log output.
- `--type <t>` — force `replication` or `pipeline` routing. Auto-detected by default via the execution's `job_type`.
- `-o, --output text|json` — `text` (default) prints human-readable banners + log bodies; `json` emits the raw task/step records array (includes config, rows/bytes stats, timestamps, output).

Backed by `POST /execution/replication-tasks` for replication/query/monitor executions and `POST /execution/pipeline-steps` for pipelines. The log text lives in the `output` field of each task/step.

---

## 14. `sling platform files`

Manage project files stored on the platform. For bulk push from local disk, prefer `sling platform sync`.

### `files list`

```bash
sling platform files list
sling platform files list -o json | jq '.[].name'
```

Columns (table): `Name`, `Size`, `Updated`. `-o json` emits the full file records.

### `files get <name>`

Print a project file's body to stdout. Output is the raw file body, **not** JSON-wrapped, so shell redirection works:

```bash
sling platform files get replications/hackernews.yaml
sling platform files get replications/hackernews.yaml > /tmp/hackernews.yaml
```

### `files save <name>`

Create or update a project file. For Sling job files (replication/pipeline/monitor/query), the server parses and validates the content before saving, and auto-creates a default job for new files (the response includes `default_job_id`).

```bash
# inline body
sling platform files save replications/foo.yaml --body 'source: PG
target: SF
streams:
  public.users: {}
'

# from a local file
sling platform files save replications/foo.yaml -f ./local_repl.yaml

# from stdin
cat ./local.yaml | sling platform files save replications/foo.yaml -f -

# create an empty directory marker
sling platform files save replications/archive/ --dir

# JSON response (useful for default_job_id)
sling platform files save replications/foo.yaml -f ./local.yaml -o json | jq .default_job_id
```

Flags:
- `-f, --file <path>` — read body from a local path (`-` means stdin).
- `-b, --body <text>` — inline body. Mutually exclusive with `--file`.
- `--dir` — create a directory marker instead of a file (body is ignored).
- `-o, --output json|table` — `json` prints the full file record; default prints `Saved file <name> (<n> bytes)` plus any `default_job_id` returned.

Backed by `POST /project/file/save` with `{"file": {"name", "body", "is_dir"}}`.

### `files delete <name>`

Hard-delete a file on the platform.

```bash
sling platform files delete replications/old.yaml        # prompts Y/N
sling platform files delete replications/old.yaml -f      # no prompt
```

Flags:
- `-f, --force` — skip the Y/N prompt.

Note: the server performs a hard delete immediately; the CLI prompt is the only safety net.

### `files rename <old-name> <new-name>`

Rename a file on the platform. The server also cascades the rename to any jobs referencing the old path.

```bash
sling platform files rename replications/old.yaml replications/new.yaml
```

---

## 15. `sling platform connections`

Manage the connections in the project `env.yaml` on the platform. Each subcommand needs a token scope: `list`/`get` need `connections:read`, `test` needs `connections:use`, `save`/`delete` need `connections:write`. The platform masks secret values in all output.

### `connections list`

```bash
sling platform connections list
sling platform connections list -o json
```

Columns (table): `Name`, `Type`, `Kind`, `Source`, `Agent`. `Agent` has a value only for a connection that exists only on an agent.

### `connections get <name>`

```bash
sling platform connections get MY_POSTGRES            # table: name, type, source, read-only, then one row per property
sling platform connections get MY_POSTGRES -o yaml    # `connections:` map, valid input for `connections save`
sling platform connections get MY_POSTGRES -o json
```

A masked secret shows as `********`. `${VAR}` and `ref+` values stay as they are. A connection that exists only on an agent is read-only.

### `connections save [name]`

Create or update connections. `--file`/`-f` is required (a YAML or JSON file, or `-` for stdin).

```bash
sling platform connections save MY_POSTGRES -f pg.yaml     # file holds the properties of one connection
sling platform connections save -f connections.yaml        # file has a `connections:` map; saves every entry
```

- With a name and a `connections:` file, only that entry is saved. Without a name, the file must have a `connections:` map.
- By default the properties merge into the stored entry. `--replace` replaces the stored entry.
- A value of `********` keeps the stored value, so `get -o yaml` output can be saved back unchanged.
- A literal value in a secret field (e.g. `password`) is refused before the request: use `${VAR}` or a `ref+...` value. `--allow-literal` sends it; the platform moves it to the `env:` block and puts a `${VAR}` reference in the connection.
- `-o json` prints the platform response (a list for a `connections:` file with no name).

### `connections delete <name>`

```bash
sling platform connections delete MY_POSTGRES --force   # --force/-f skips the confirmation prompt
```

`save` and `delete` cannot change a connection that exists only on an agent.

### `connections test <name>`

Test that a project connection is valid. Requires a running agent for most connection types (the request is forwarded to the connection's agent).

```bash
sling platform connections test MY_POSTGRES
sling platform connections test MY_POSTGRES --agent agent_abc123 -o json
```

On success: prints `Connection MY_POSTGRES: valid` (with `--agent`: `... valid on agent <agent_id>`). `-o json` prints `{"agent":"...","name":"MY_POSTGRES","valid":true}`. On failure: exits non-zero with an error that starts with `Connection MY_POSTGRES: invalid`. Use `--agent` for a `ref+` secret that resolves only on one agent.

---

## 16. Job Payload Reference

The full `Job` JSON shape accepted by `save` and returned by `get`:

```json
{
  "id": "job_0vnx9sjkjzmd95nh",
  "project_id": "proj_n18xna6rr1ixvfi7",
  "file_name": "replications/hackernews.yaml",

  "name": "Hacker News [incremental]",
  "type": "replication",
  "description": "",
  "status": "OK",
  "active": true,
  "agent_id": null,

  "streams": [],
  "tags": [],
  "schedules": ["0 * * * *"],
  "timezone": "UTC",
  "group": null,

  "config": {
    "mode": "incremental",
    "limit": null,
    "offset": null,
    "primary_key": null,
    "incremental_key": "id",
    "incremental_policy": "default",
    "incremental_interval": null,
    "range": null,
    "threads": 4,
    "variables": [
      {"key": "SLING_AGENT_ID", "val": "agent_xyz"}
    ],
    "policy": "queue",
    "retry": false,
    "retries": 2,
    "timeout": 60,
    "binary_channel": "stable"
  },

  "notification_settings": {
    "on_success": false,
    "on_failure": true,
    "on_warning": true,
    "on_linger": false,
    "on_empty": false,
    "on_schema_change": false,
    "on_freshness": false,
    "on_anomaly": false,
    "emails": ["ops@example.com"],
    "include_log": true
  },

  "executed": "2026-04-17T13:59:37.618971Z",
  "scheduled": "2026-04-18T00:00:00Z",
  "created": "2026-04-10T09:00:00Z",
  "updated": "2026-04-17T13:59:37.619709Z"
}
```

### Field-by-field

| Field | Type | Notes |
|---|---|---|
| `id` | string | `job_`-prefixed. Omit or empty → create; present → update. |
| `project_id` | string | Set by server from token; you do not need to provide. |
| `file_name` | string | Path to the YAML file in the project (e.g. `replications/foo.yaml`). Must exist via `sync` first. |
| `name` | string | Human-readable job name. |
| `type` | enum | `replication` \| `pipeline` \| `query` \| `monitor` \| `build`. Required. |
| `description` | string | Optional. |
| `status` | string | `OK` \| `Error` \| `Failing`. Defaults to `OK` on create. |
| `active` | bool | If true, runs on `schedules`. Requires paid plan. |
| `agent_id` | string? | Resolved from `config.variables["SLING_AGENT_ID"]`. `null` means any agent. |
| `streams` | string[] | Subset of streams to run. Empty = all streams in file. |
| `tags` | string[] | Free-form tags. |
| `schedules` | string[] | Cron expressions (any valid 5-field cron). Can be multiple. |
| `timezone` | string | IANA tz, e.g. `America/New_York`. Applied to all `schedules`. |
| `group` | string? | Concurrency group — jobs sharing a group run serially. |
| `config` | object | See below. |
| `config.mode` | string | `full-refresh` \| `incremental` \| `truncate` \| `snapshot` \| `backfill`. |
| `config.threads` | int | Parallelism. `>1` requires paid plan. |
| `config.retries` | int | Retry count on failure. |
| `config.timeout` | float | Minutes. `0` or unset = no limit. |
| `config.policy` | enum | `cancel` \| `queue` \| `skip` — what to do when a new run starts while one is running. |
| `config.variables` | `[{key,val}]` | Runtime env vars. `SLING_AGENT_ID` here pins the job to an agent. |
| `config.binary_channel` | enum | `stable` \| `development`. |
| `notification_settings.*` | bool/string[] | Per-event email triggers. `emails` is a list of recipients. |
| `executed`, `scheduled`, `created`, `updated` | datetime | Server-maintained — any values you send are ignored. |

---

## 17. Common Workflows

### Bootstrap a new project from scratch

```bash
export SLING_PROJECT_TOKEN=...
cd ~/my-project
sling init
# ... write replications/nightly.yaml ...
sling platform sync -f
sling platform jobs save --payload '{"name":"nightly","type":"replication","file_name":"replications/nightly.yaml","active":true,"schedules":["0 2 * * *"],"timezone":"UTC","config":{"mode":"incremental","threads":4}}'
```

### Edit a job's schedule

```bash
sling platform jobs get job_abc123 > /tmp/j.json
# edit schedules[] in /tmp/j.json
sling platform jobs save --file /tmp/j.json
```

### Toggle `active` via jq

```bash
sling platform jobs get job_abc123 \
  | jq '.active = false' \
  | sling platform jobs save --file -
```

### Promote config from one job to another

```bash
sling platform jobs get job_src > /tmp/src.json
sling platform jobs get job_dst \
  | jq --slurpfile src /tmp/src.json '.config = $src[0].config | .notification_settings = $src[0].notification_settings' \
  | sling platform jobs save --file -
```

### Trigger + wait in CI

```bash
sling platform jobs trigger job_abc123 --wait
# exits non-zero on non-Success, so CI fails the step
```

---

## 18. Troubleshooting

### "did not provide the SLING_PROJECT_TOKEN environment variable"

Set `SLING_PROJECT_TOKEN` in your shell or `~/.sling/env.yaml`. The token is a 36-character UUID from `Settings > API Tokens` on the platform UI.

### "invalid project token"

Token exists but the platform rejected it. Usually revoked, expired, or from a different environment (prod token against `ENV=staging` etc.).

### `save` fails with "invalid job type"

`type` is missing or not one of `replication`/`pipeline`/`query`/`monitor`. Required on create.

### `save` fails with "please upgrade your plan ..."

The project is on the Free plan and you are setting `active: true`, `config.threads > 1`, or `config.retry: true`. Upgrade or relax the config.

### `save` for a monitor job fails with "monitors require an Advanced plan"

Exactly what it says — Advanced plan required for `type: monitor`.

### `get` or `save` returns "error compiling next scheduled. Invalid expression?"

One of the entries in `schedules` is not a valid cron expression. Use 5-field cron (`minute hour day-of-month month day-of-week`).

### `trigger <id>` says "Did not provide job-id"

Positional argument must start with `job_`. If you passed an exec ID or mistyped the prefix, the CLI will not accept it.

### `save --file /tmp/x.json` says "invalid JSON payload"

The file is empty or malformed. A common cause: you tried to redirect `get` output into the file but `get` failed (e.g. token invalid), leaving a zero-byte file. Confirm with `wc -c /tmp/x.json` and re-run `get` with errors surfaced.

### Self-hosted platform

Set `SLING_PLATFORM_HOST=https://your-host.example.com` before any command. The token is validated against that host's `project/token/get` endpoint instead of `licensing.slingdata.io`.

---

## 18. Platform MCP HTTP server

The server also speaks MCP Streamable HTTP at `POST|GET|DELETE /mcp`. Authenticate with the same project token:

```
Authorization: Sling-Project-Token <uuid>
```

Claude Code:

```bash
claude mcp add --transport http sling-platform https://<server>/mcp \
  --header "Authorization: Sling-Project-Token <token>"
```

Tools (one coarse tool per domain, `action` + `input`): `project`, `files`, `jobs`, `executions`, `connections`, `replications`, `pipelines`, `builds`, `monitors`, `agents`, `specs`, `research`, `guides`. Call `docs` on a tool before other actions. `jobs.trigger` returns `{exec_id}` — poll `executions.status` (stateless; no server push). Turn on **MCP server** in Settings → AI & MCP. All `connections` actions except `list`, both `replications` actions and all `builds` actions require an online agent. `connections.preview`, `connections.exec`, `replications.preview`, `builds.preview` and `builds.explain` also require **Let AI see data**. `connections.exec` runs **read-only** SQL only — queries are parsed and must be a single read-only statement; mutating statements, DDL, and locking clauses are rejected. Never issue destructive or altering commands (INSERT/UPDATE/DELETE/DDL). Long queries are supported; client disconnect cancels the query. Optional `query_id` on `exec` plus `connections.exec_cancel` cancels from another session. Token, user, org, and billing routes are not exposed. `project.git_push` pushes the project files to git.
