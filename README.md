# storage-tunnel

Share folders of storage machines with client PCs anywhere, through one
public relay server. The storages and the clients only make **outbound**
connections, so they can sit behind NAT or firewalls. On the clients each
shared folder appears as a partition (a drive letter on Windows, a mount
point on Linux) that shows the real size, used and free space of the
storage's disk.

```mermaid
flowchart LR
  subgraph Storages
    S1["storage (main)<br/>/var/lib/raw/metadata"]
    S2["storage (replica)<br/>receives copies"]
  end
  R(("server<br/>public relay<br/>TCP 7443"))
  subgraph Clients
    C1["Linux PC<br/>~/StorageTunnel/metadata"]
    C2["Windows PC<br/>R: Raw Metadata"]
  end
  S1 -- outbound TLS --> R
  S2 -- outbound TLS --> R
  C1 -- outbound TLS --> R
  C2 -- outbound TLS --> R
```

There are three programs, one per role. Each can run in the foreground
(`run`) or be installed as a system service (`install`) that starts at boot
and restarts automatically.

| Program | Runs on | Purpose |
|---|---|---|
| `server` | the public Linux machine | Relays traffic, knows who is online, never stores files |
| `storage` | each machine with folders to share (Linux or Windows) | Serves its folders to the clients it granted |
| `client` | each PC that uses the folders (Linux or Windows) | Mounts the granted folders as partitions; also has command-line transfers |

## Contents

- [Features](#features)
- [Requirements](#requirements)
- [Quick start](#quick-start)
- [Use cases](#use-cases)
- [Permutations and combinations](#permutations-and-combinations)
- [Settings window](#settings-window)
- [Commands](#commands)
- [Configuration](#configuration)
- [Operations](#operations)
- [Monitoring and alerts](#monitoring-and-alerts)
- [High availability](#high-availability)
- [Packages and updates](#packages-and-updates)
- [Security](#security)
- [Testing](#testing)
- [Limitations](#limitations)
- [Building](#building)
- [License](#license)

## Features

- **Partitions on the clients:** WinFsp drive letters on Windows (the first
  free letter starting from R:), FUSE mounts on Linux. The volume name is
  the drive name the storage chose, and the size, used and free figures
  come from the storage's real disk (or a quota).
- **Access control on the storage:** each folder lists the client IDs
  allowed to use it, read-write or read-only per client. Clients that are
  not listed see nothing.
- **Settings window** on Windows and Linux: IDs, Folder-Replica-IDs, shared
  folders, clients, drive letters and settings without editing YAML
  ([details](#settings-window)).
- **End-to-end encryption** between storage and client (TLS 1.3, AES-GCM
  with hardware AES when both CPUs support it). The relay only sees
  encrypted bytes. It can be switched per storage.
- **Direct LAN connections:** a client on the same network as a storage
  connects straight to it (same keys and encryption) and falls back to the
  relay when that fails.
- **Replicas:** another storage started with a folder's secret replica ID
  receives a copy of every file and folder that clients create or write
  there. New files and folders are created on the main storage first. What
  a replica misses while it is down is remembered on the client (on disk)
  and copied when it is back; `client verify-replicas -fix` compares and
  repairs a whole folder.
- **Disk guard:** a folder is only served from the disk it was shared from.
  If that disk is not mounted after a reboot, the folder waits for it
  instead of filling the system disk.
- **Speed:** 8 parallel connections and 8 transfer workers per storage. On
  Windows, small writes are combined into 1 MiB requests, reads use an
  adaptive read-ahead of 4–16 MiB and missing names are cached for a second.
  Optional zstd compression (through the relay by default) and resumable
  uploads and downloads of large files.
- **Recovery:** everything reconnects by itself after a server restart, a
  storage reboot or a network loss. With a [backup relay](#high-availability)
  agents switch over within seconds and come back when the main one returns.
- **Offline queue:** command-line uploads to an offline storage are queued
  and delivered when it comes back.
- **Hardening on the relay:** connection, failed-handshake and request rate
  limits per source IP. Invalid replica claims are dropped silently, and a
  lock-free sharded directory tracks health.
- **Monitoring:** `server status`, a Prometheus `/metrics` endpoint and
  alerts by webhook or command for machines offline, folders waiting for
  their disk, full disks, replicas down and clock differences.
- **Packages and signed updates:** `.deb`, `.rpm`, `.msi` and archives; agents
  update themselves from the relay, verified with an ed25519 release key.

## Requirements

| Machine | OS | Needs |
|---|---|---|
| server | Linux (amd64 or arm64) | A public IP or name, and inbound TCP 7443 |
| storage | Linux or Windows | Outbound TCP 7443 to the server |
| client | Linux or Windows | Outbound TCP 7443, plus FUSE 3 (Linux) or WinFsp (Windows) for partitions |

The programs are single static executables of about 7–9 MB with no other
runtime libraries. FUSE 3 and WinFsp installers ship in `dist/` and install
without internet access:

```sh
sudo dist/linux-amd64/install-deps.sh          # Linux client: FUSE 3
```

```bat
dist\windows-amd64\install-deps.cmd            :: Windows client, as Administrator: WinFsp
```

## Quick start

The example uses server `203.0.113.10`, a storage sharing
`/var/lib/raw/metadata`, one Linux client and one Windows client. Copy the
matching binaries from `dist/` to `/opt/storage-tunnel/bin` (Linux) or
`C:\Program Files\storage-tunnel\bin` (Windows).

### 1. Server (public Linux machine)

```sh
sudo server init -public 203.0.113.10     # config, TLS certificate and key
sudo server install                       # service: storage-tunnel-server
server status                             # who is connected
```

### 2. Clients: get each PC's ID

Linux:

```sh
sudo install-deps.sh                      # FUSE 3, once
client init -server 203.0.113.10          # prints: This PC's ID: H2LW-6NBQ-X9DE-C4TM-P3VK
```

Windows, in an Administrator prompt:

```bat
install-deps.cmd
client init -server 203.0.113.10
```

### 3. Storage: share a folder with those IDs

```sh
storage share /var/lib/raw/metadata \
    -client "H2LW-6NBQ-X9DE-C4TM-P3VK=Raw Metadata" \
    -client "V5RA-8KGT-J1MZ-N7QS-E2YH=Raw Metadata" \
    -server 203.0.113.10
sudo storage install                      # service: storage-tunnel-storage
```

The folder is created if it does not exist. `share` prints the folder's
**replica ID**; keep it secret.

### 4. Clients: start the service

```sh
sudo client install                       # Linux: mounts ~/StorageTunnel/<name> (or /mnt/<name> as root)
```

```bat
client install                            :: Windows: drive R: "Raw Metadata" appears in Explorer
```

Clients add newly granted folders by themselves (`auto_accept: true`), so
granting another PC later only needs step 3 on the storage.

Instead of steps 2–4 on the command line you can use the
[settings window](#settings-window) (`client gui`, `storage gui`, or the
Start menu entry on Windows).

### 5. Optional: a replica on a second storage

On the second storage machine:

```sh
storage replicate /var/lib/raw/metadata -replica-id <replica ID from step 3> -server 203.0.113.10
sudo storage install
```

Within the replica check interval (10 s by default), every client starts
copying what it creates and writes to this folder too.

## Use cases

| # | Use case | How |
|---|---|---|
| 1 | Office PCs use the data on a server in a data centre, with no VPN and no inbound ports at either end | One `server` on a public machine; storages and clients connect out to it |
| 2 | One folder, many PCs, each seeing it as a drive | `storage share <folder> -client ID1 -client ID2 ...` |
| 3 | Some PCs may only read | `-read-only` for those IDs (per client), or `read_only: true` on the share (everyone) |
| 4 | Several folders from one machine as separate drives | Run `storage share` once per folder; each gets its own drive name |
| 5 | Folders from several storage machines on one PC | Each storage grants the PC; the client mounts all of them (R:, S:, T: ...) |
| 6 | The same folder shows a different name on each PC | `-client "ID=Drive Name"` per client |
| 7 | A copy of everything written, on another machine | `storage replicate` on the second machine with the folder's replica ID |
| 8 | Copies on several machines | Run `replicate` with the same replica ID on each; clients copy to every healthy replica |
| 9 | Limit which machines may hold copies, even if the replica ID leaks | `replica_allow: [storage IDs]` on the original folder |
| 10 | Report a smaller size to clients than the disk has | `quota_bytes` on the share |
| 11 | Trusted network, maximum speed | `storage encrypt off`; the client-to-server link stays TLS |
| 12 | Scripted or bulk transfers without a mount | `client put`, `client get`, `client ls`, `client mkdir`, `client rm` |
| 13 | Upload while the storage is down | `client put` queues; delivered automatically, or now with `client sync` |
| 14 | Measure the link | `client bench -size 64 -files 4` |
| 15 | Only known machines may even connect to the relay | `allow: [IDs]` in `server.yaml` (reloaded live) |
| 16 | The shared disk is mounted late, or remounted | The storage creates a missing folder and follows a disk mounted over it |
| 17 | Keep running unattended | `install` on every machine; everything reconnects after reboots and outages |
| 18 | Manage a Windows PC or storage without the command line | Start menu → "storage-tunnel client settings" / "storage-tunnel storage settings" |
| 19 | Client and storage in the same office | Nothing to do: they connect directly (`direct`), the relay is the fallback |
| 20 | Slow or metered internet link | `transfer.compression: auto` (default) compresses through the relay; `on` also on the LAN |
| 21 | Large uploads over an unreliable link | Interrupted transfers of large files resume where they stopped |
| 22 | The relay must not be a single point of failure | A second relay with the same certificate, listed under `server.backups` |
| 23 | Get told when something breaks | `alerts` in `server.yaml` (webhook for Slack/Teams/ntfy, or a command) |
| 24 | Roll out a new version to every machine | `server publish <release>`; agents with `updates: auto` install it |
| 25 | Shared disk missing after a reboot | The folder waits for its disk (`server status` shows it) instead of using the system disk |

## Permutations and combinations

These tables describe the expected behaviour for every combination that the
automated and on-device tests cover (see [Testing](#testing)).

### Client platform × access method

| Client | Partition | Name shown | Command line |
|---|---|---|---|
| Linux, service as root | `/mnt/<name>` | `tunnel-storage` in `df -Th` (type `fuse.storage-tunnel`) | `client ls/put/get/...` |
| Linux, service as a user | `~/StorageTunnel/<name>`, visible to root and other users | same | same |
| Windows (service as LocalSystem) | First free letter from R:, visible to every logged-in user | Explorer: `<drive name> (R:)` with real size | `client.exe ls/put/get/...` |

### Grant × operation

| Operation | Read-write grant | Read-only grant | Not granted |
|---|---|---|---|
| List, read, copy from | ✅ | ✅ | ❌ folder not visible |
| Create file or folder | ✅ | ❌ permission denied | ❌ |
| Write, overwrite, append, truncate | ✅ | ❌ | ❌ |
| Rename, delete | ✅ | ❌ | ❌ |
| Size, used and free | ✅ real figures (or quota) | ✅ | ❌ |

Files created from Windows arrive on the storage with mode `0644` and
folders with `0755`, owned by the storage service's account.

### Encryption: main storage × replica

`encrypt` is set per storage (`storage encrypt on|off`); each client follows
the storage it talks to. Every combination works, and each link negotiates
its own security.

| Main storage | Replica | Client ↔ main | Client ↔ replica | Result |
|---|---|---|---|---|
| on | on | AES-GCM end to end | AES-GCM end to end | ✅ data identical on both |
| on | off | AES-GCM end to end | – | ⚠️ main ✅, **no copies** sent to the replica |
| off | on | relay TLS only | AES-GCM end to end | ✅ |
| off | off | relay TLS only | relay TLS only | ✅ fastest |

The client-to-server and storage-to-server connections always use TLS with
a pinned certificate; "relay TLS only" means the relay could read the data.

Copies of an encrypted folder never travel unencrypted: when the main
storage encrypts and the replica does not, the client keeps working with the
main storage, sends nothing to that replica and logs a warning until
`storage encrypt on` is run on the replica. The rule follows the main
storage's `encrypt` setting, not the route: a direct LAN link is always TLS,
but a main storage with `encrypt: off` reached directly still counts as
unencrypted, so its copies go to an unencrypted replica as usual.

### Replica state × operation

"Copied" means the client sends the same request to the replica in parallel
with the main storage.

| Operation by a client | Replica healthy | Replica down | No replica |
|---|---|---|---|
| Create folder | main ✅, copied ✅ | main ✅, not copied | main ✅ |
| Create or write file | main ✅, copied ✅ | main ✅, not copied | main ✅ |
| Overwrite or append | main ✅, copied ✅ | main ✅, not copied | main ✅ |
| Set times or mode | main ✅, copied ✅ | main ✅ | main ✅ |
| Rename | main ✅, **not** copied | main ✅ | main ✅ |
| Delete file or folder | main ✅, **not** copied (replica keeps it) | main ✅ | main ✅ |
| Read | main only | main only | main only |
| Caught up later | – | ✅ files and folders changed meanwhile | – |

New files and folders are created on the main storage first, then on the
replicas; writes go to all of them in parallel. A replica that goes down is
dropped at the first failed copy and picked up again at the next check
(`replica_check_interval`, 10 s by default). The client remembers every path
the replica missed (on disk, so it survives reboots) and copies their
current state from the main storage once the replica is healthy again. A
renamed file is caught up under its new name; the replica keeps the old one.
`client verify-replicas [path] -fix` compares a whole folder and copies what
is missing or different.

### Requests that reach a replica folder

| Request | Allowed |
|---|---|
| Create folder, create or write file, set times or mode, folder size | ✅ |
| Temporary-file steps of an upload (`.<name>.st-xxxxxxxx.tmp`) | ✅ |
| Read file contents, list folder | ❌ refused |
| Delete, rename, remove folder | ❌ refused |
| Requests from a client of the original folder that is read-only | ❌ refused |
| Requests from a client not granted on the original folder | ❌ refused |

### Replica ID combinations

| Storage started with | Result |
|---|---|
| The correct replica ID of a folder | Registered as a replica; listed in `server status` as `REPLICA OF <folder>` |
| The same replica ID on several machines | Each is a replica; clients copy to all healthy ones |
| A wrong but well-formed ID | Silently ignored: it gets no error and no data (`N unknown` in `server status`) |
| A malformed ID or a forged proof | Dropped silently by the server |
| A correct ID on a storage not in `replica_allow` | Ignored |
| Another folder's ID | Becomes a replica of that folder only; IDs are unique per folder |

### Online state × access method

| Situation | Partition | Command line |
|---|---|---|
| Everything online | ✅ read and write | ✅ |
| Main storage offline | Stays mounted; the folder looks empty, and operations fail with "network location cannot be reached" (Windows) or "Host is down" (Linux) | `ls/get` fail; `put/mkdir/rm` are queued |
| Main storage back | Works again without remounting | Queue delivered automatically |
| Replica offline | ✅ unaffected | ✅ unaffected |
| Server restarted | Reconnects within seconds; mounts stay | ✅ |
| Storage machine rebooted | Service starts at boot; clients reconnect | ✅ |
| Shared folder missing on the storage (disk not mounted) | Folder created at service start and on the next request | ✅ |
| Disk mounted over the shared folder later | Storage switches to it within 2 s | ✅ |
| Client PC rebooted | Service mounts the drives again at boot | ✅ |
| Shared folder's disk not mounted (disk guard) | Folder waits; `server status` shows "waiting for disk" | ✅ once the disk is mounted |
| Main relay down, backup configured | Agents switch to the backup within seconds; mounts stay | ✅ |
| Main relay back | Agents return to it within a minute | ✅ |

### Route × compression

`transfer.compression` is set on the client; `compression` on the storage can
refuse it. Only data that shrinks by at least 10 % is sent compressed.

| Client setting | Storage setting | Through the relay | Direct LAN |
|---|---|---|---|
| `auto` (default) | `on` (default) | compressed | not compressed |
| `on` | `on` | compressed | compressed |
| `off` | any | not compressed | not compressed |
| any | `off` | not compressed | not compressed |

### Security combinations at the relay

| Attempt | Result |
|---|---|
| Unknown ID connects while `allow` is empty | Connects, but sees only folders granted to it (none) |
| ID not in `allow` | Refused |
| Connection flood from one IP | Over the rate limit: dropped |
| Repeated failed handshakes | Penalised; the IP gets throttled |
| Request flood from one machine | Over the rate limit: rejected |
| Client asks for a storage that did not grant it | "peer unavailable" (the same answer as offline) |

## Settings window

`client gui` and `storage gui` open a settings window; on Windows the
installer adds Start menu entries for them, and double-clicking `client.exe`
or `storage.exe` opens it too. It asks for administrator rights (the
settings and the service need them) and shows as an app window in
Microsoft Edge; on Linux it opens in the browser.

| Window | Shows and changes |
|---|---|
| Storage | Storage ID (copy), every shared folder with its path, disk state and **Folder-Replica-ID** (show/copy), its clients with drive name and access (add, edit, remove), share a new folder, keep copies of another storage's folder, stop sharing; settings: name, server, backup servers, encryption, compression, direct LAN port, updates; service install/restart; connection check |
| Client | **Client ID** (copy), connect to a server, every storage with its folders, drive letter or mount folder, access and replicas; change the drive letter, stop mounting a folder, rename or remove a storage; settings: name, server, backup servers, add storages automatically, compression, direct LAN, parallel transfers, updates; service install/restart; connection check |

Changes are saved to the same YAML file and the running service applies
them by itself (drive changes immediately, connection settings after a
quick reconnect). The window is served on `127.0.0.1` only, with a random
token per window, and closes when its browser window is closed.

## Commands

Every command accepts `-config <file>`; `<program> help` lists them all.

### server

| Command | Purpose |
|---|---|
| `init -public <ip>` | First-time setup: config, self-signed certificate |
| `run` | Run in the foreground |
| `status [-json]` | Connected storages and clients, health, settings, replicas |
| `cert` | Print the TLS certificate fingerprint |
| `validate` | Check the config |
| `test-alert` | Send a test alert to the configured webhook or command |
| `publish <release folder>` | Offer a signed release to the agents |
| `update [-check] [-force]` | Install the published release on this server |
| `install` / `uninstall` | System service |

### storage

| Command | Purpose |
|---|---|
| `share <folder> -client <ID>[=<drive name>] [-read-only] [-drive <name>] [-name <share>] [-server <ip>]` | Share a folder (created if missing) or add clients |
| `replicate <folder> -replica-id <ID> [-name <share>] [-encrypt=false] [-server <ip>]` | Keep a copy of another storage's folder |
| `unshare <share> [-client <ID>]` | Stop sharing, or remove one client |
| `list` | Shares, clients, access and replica IDs |
| `share ... -any-disk` | Serve the folder from whatever disk is mounted there (default: only the disk it is on now) |
| `encrypt on\|off` | End-to-end encryption for all clients |
| `id` | Print this storage's ID |
| `gui` | Settings window |
| `update [-check] [-force]` | Install the newest release the server offers |
| `run`, `validate`, `install`, `uninstall` | As above |

A running storage picks up changes to its config automatically; no restart
is needed after `share`, `unshare` or `encrypt`.

### client

| Command | Purpose |
|---|---|
| `init -server <ip>` | First-time setup; prints this PC's ID |
| `id` | Print this PC's ID |
| `storages` | Storages that share with this PC: status, encryption, drive, mount, replicas, queue |
| `df` | Size, used and free space of every share |
| `ls [path]`, `get <remote> [local]`, `put <local> [remote]`, `mkdir <path>`, `rm <path>` | Command-line file access (`-storage`, `-share` select the target) |
| `queue`, `sync` | Show or deliver changes queued for an offline storage |
| `verify-replicas [path] [-fix]` | Compare a folder with its replicas; `-fix` copies what they miss |
| `bench [-size MiB] [-files N]` | Upload and download speed test |
| `gui` | Settings window |
| `update [-check] [-force]` | Install the newest release the server offers |
| `run`, `validate`, `install`, `uninstall` | As above |

## Configuration

Configs are YAML files created with defaults on first use. Annotated
examples are in [`configs/`](configs).

| OS | Default location |
|---|---|
| Linux, as root | `/etc/storage-tunnel/<role>.yaml` |
| Linux, as a user | `~/.config/storage-tunnel/<role>.yaml` (`sudo <role> install` keeps using it and runs the service as that user) |
| Windows | `C:\ProgramData\storage-tunnel\<role>.yaml` |

Settings you are most likely to change:

| File | Setting | Default | Meaning |
|---|---|---|---|
| `server.yaml` | `listen` | `:7443` | Public port |
| `server.yaml` | `allow` | `[]` (any) | IDs allowed to connect |
| `server.yaml` | `admin_listen` | `127.0.0.1:7480` | Local endpoint used by `server status` and `/metrics` |
| `server.yaml` | `alerts.webhook`, `alerts.command` | off | Where alerts go ([details](#monitoring-and-alerts)) |
| `server.yaml` | `updates_dir` | `/var/lib/storage-tunnel/updates` | Release offered to the agents |
| `server.yaml` | `standby` | `false` | `true` on a backup relay |
| `storage.yaml` | `encrypt` | `false` (`share` prints how to turn it on) | End-to-end encryption |
| `storage.yaml` | `compression` | `on` | `off` refuses compression for every client |
| `storage.yaml` | `direct.listen`, `direct.addresses` | `:7444`, this PC's IPs | Direct LAN port (`off` = relay only) and the addresses announced |
| `storage.yaml` | `shares[].filesystem` | disk at `share` time | Disk the folder is served from (empty = any) |
| `storage.yaml` | `shares[].read_only`, `clients[].read_only` | `false` | Read-only for everyone or per client |
| `storage.yaml` | `shares[].quota_bytes` | `0` (real disk) | Size reported to clients |
| `storage.yaml` | `shares[].replica_allow` | `[]` | Storage IDs allowed to hold copies |
| `client.yaml` | `storages[].mounts[].target` | first free letter from R: / `~/StorageTunnel/<name>` | Where the partition appears |
| `client.yaml` | `storages[].mounts[].disabled` | `false` | Keep a folder known but not mounted |
| `client.yaml` | `transfer.workers` | `8` | Parallel transfers per storage (1–64) |
| `client.yaml` | `transfer.compression` | `auto` | `auto` = through the relay only, `on` = also direct, `off` |
| `client.yaml` | `direct` | `on` | Connect straight to storages on the same network |
| `client.yaml` | `replica_check_interval` | `10s` | How often replica health is refreshed (1 s – 10 min) |
| all | `server.connections` | `8` | Parallel connections to the server |
| storage, client | `server.backups` | `[]` | Backup relays ([details](#high-availability)) |
| storage, client | `updates` | `notify` | `notify` (log it), `auto` (install and restart) or `off` |
| all | `log.level`, `log.file_level`, `log.keep_days` | `info`, `warn`, `30` | Logging |

## Operations

```text
$ server status
Server version dev, 2 storage(s), 2 client session(s)

STORAGE     ID                        HEALTH   CONNS  ENCRYPT  FOLDERS              REPLICA OF  UPTIME  SETTINGS
nas         K4QD-7HWA-M2XP-9TRE-B6LN  healthy  8      on       metadata(2 clients)  -           7m44s   connections=8 heartbeat=15s transport=tls
backup      Q8ZM-3VCJ-T5YH-W1KD-R7FA  healthy  8      on       -                    metadata    6m36s   connections=8 heartbeat=10s transport=tls

CLIENT           ID                        SESSION  HEALTH   CONNS  UPTIME    SETTINGS
linux-pc         H2LW-6NBQ-X9DE-C4TM-P3VK  21       healthy  8      1h46m43s  workers=8 replica_check=10s mounts=1 os=linux
DESKTOP-WIN01    V5RA-8KGT-J1MZ-N7QS-E2YH  26       healthy  8      16m28s    workers=8 replica_check=10s mounts=1 os=windows

FOLDER    OWNER                     OWNER STATUS  REPLICA TAG                   REPLICAS
metadata  K4QD-7HWA-M2XP-9TRE-B6LN  online        X7PLMV2QDK9WTRHN4CZEJ6BYAF3S  backup(healthy)
```

| Task | Command |
|---|---|
| Health of every machine | `server status` (on the server) |
| What a PC can reach | `client storages`, `client df` |
| Service state | `systemctl status storage-tunnel-<role>` / `sc query storage-tunnel-<role>` |
| Live logs | `journalctl -u storage-tunnel-<role> -f` (Linux) |
| Warning and error files | `/var/log/storage-tunnel/<role>_YYYYMMDD.log`, `C:\ProgramData\storage-tunnel\logs\` |
| Grant a new PC | `client init` on the PC, then `storage share <folder> -client <ID>` on the storage |
| Revoke a PC | `storage unshare <share> -client <ID>` |

How the services run:

- **Linux:** systemd units with `Restart=always`. The storage unit runs a
  root pre-start step (`storage prepare`) that creates missing shared
  folders for the service account.
- **Windows:** Service Control Manager services. `client.exe` runs as
  LocalSystem, mounts the drive globally and announces it to Explorer in
  every user session.

## Monitoring and alerts

`server status` shows every connected machine, problems such as folders
waiting for their disk, full disks, replicas down and clock differences, and
an OFFLINE table of machines that were connected and have been gone for more
than 2 minutes (forgotten after 7 days).

The admin endpoint also serves Prometheus metrics:

```sh
curl -s http://127.0.0.1:7480/metrics     # storage_tunnel_agents, _problems, _offline_agents, ...
```

Alerts are sent when a problem has lasted `delay`, repeated every `repeat`
while it lasts, and once more when it is resolved:

```yaml
alerts:
  webhook: https://ntfy.sh/my-topic          # JSON POST with "text" (Slack, Teams, ntfy, ...)
  command: ["/usr/local/bin/notify.sh"]      # gets ST_ALERT_* environment variables
  delay: 1m
  repeat: 6h
  ignore: ["client/offline"]                 # by role and/or kind
```

`server test-alert` sends a test message.

## High availability

A second relay keeps everything working while the main one is down.

1. Set up the backup machine like the main server, but copy the main
   server's `server.crt` and `server.key` (in `/etc/storage-tunnel/`) to it
   **before** `server init`, so agents trust it with the fingerprint they
   already pinned. Add `standby: true` to its `server.yaml`.
2. On every storage and client add it to the config (or in the settings
   window under "Backup servers"):

   ```yaml
   server:
     address: 203.0.113.10:7443
     backups: ["203.0.113.20:7443"]
   ```

When the main server cannot be reached, agents connect to the backup within
seconds; storages and clients meet there, and mounts stay. While on the
backup they check the main server every minute and return as soon as it
answers, so all machines end up on the same relay again. The backup does not
report the machines that went back as offline. Publish releases on both
relays.

## Packages and updates

`scripts/release.sh <version> "<notes>"` builds every binary with the version
and the release public key embedded, signs a manifest with the release key,
and writes archives, `.deb` and `.rpm` packages (with nfpm) and `.msi`
installers (with `wixl`, when installed) to `dist/release/<version>/`.

| Package | Installs |
|---|---|
| `.deb`, `.rpm` | `/opt/storage-tunnel/bin/<role>`, `/usr/bin/storage-tunnel-<role>`, systemd service on install; the client depends on FUSE 3 |
| `.msi` | `C:\Program Files\storage-tunnel\bin`, PATH entry, Start menu settings entry; upgrades restart the service |

Updates go through the relay:

```sh
server publish dist/release/1.1.0         # verify the signature and every checksum, then offer it
client update -check                      # on any machine: what is offered
client update                             # install now
```

With `updates: auto` agents install a newer release by themselves (checked
every 6 hours) and restart; with `notify` (default) they only log it. Every
file is checked against the signed manifest before it replaces the running
binary. The release key is created once with `go run ./tools/release keygen`
and lives in `~/.config/storage-tunnel/release.key`: back it up and never
commit it.

## Security

- **Identity:** each machine has a key pair; its ID is derived from the
  public key. Storages decide which client IDs see which folders.
- **Transport:** TLS to the relay, with the server certificate pinned on
  first connect. With `encrypt: true`, a second TLS 1.3 layer runs end to
  end between client and storage, so the relay cannot read file data.
- **Folder isolation:** every path is resolved inside the shared folder, so
  `..`, absolute paths and symlinks cannot escape it.
- **Replica IDs:** each folder's replica ID is a secret. It derives a
  signing key, and only a proof and a public tag reach the server. Wrong
  claims are dropped without any reply, so guessing gives no feedback.
  `replica_allow` adds a second check.
- **Abuse limits:** per-IP connection rate, failed-handshake penalties,
  per-machine request rate and a cap on concurrent handshakes.
- **Direct connections** use the same mutual identity check as streams
  through the relay; a storage only accepts clients it shares with.
- **Updates** are only installed when the manifest's ed25519 signature and
  the file's SHA-256 match.
- **Settings window:** loopback only, random per-window token, Host check
  against DNS rebinding; changes need administrator rights.
- **Secrets in this repository:** device credentials (`test-devices.txt`),
  keys and certificates are git-ignored. Never commit them.

## Testing

```sh
go test -race ./...                       # unit and integration tests
```

The integration tests in `test/integration` start a real relay, storages
and clients in-process and cover:

- the replica matrix (main and replica encryption, read-write and read-only
  clients, every operation), destructive operations refused on replicas,
  access control, a silent wrong replica ID, a replica going down and
  coming back, a replica while the main storage is offline, unique IDs per
  folder, and the health directory;
- recovery after restarts, offline queueing, proxies and benchmarks;
- direct LAN connections and their fallback, compression, resumed uploads
  and downloads, signed updates through the relay, offline reporting,
  failover to a backup relay and back;
- connection floods, handshake throttling and request rate limits;
- a real FUSE mount on Linux, with coalesced writes and read-ahead.

On-device permutation test, run from a machine that can SSH to every device:

```sh
ST_DEV=/path/to/device-helper.sh test/devices/matrix.sh 16
```

It runs every client (the Linux mount and the Windows drives) × main/replica
encryption (four combinations) × create, write, overwrite, read back,
cross-client read, rename and delete. It then checks the files on both
storages, takes the replica down and back, takes the main storage offline,
restarts the server, and prints a PASS/FAIL table. Partitions stay mounted
afterwards.

## Limitations

- Deletes are never copied to replicas, and a rename leaves the old name on
  the replica (the new name is caught up).
- Writes through a partition while the main storage is offline fail; only
  `client put/mkdir/rm` queue.
- Windows file names are case-insensitive, while Linux storages are
  case-sensitive: avoid names that differ only in case.
- Throughput depends on the links; the client caches little, so every read
  goes to the storage.
- With a backup relay, a storage and a client that can each reach only a
  different relay cannot see each other until both reach the same one.
- Windows binaries and installers are not code-signed; SmartScreen or Smart
  App Control may ask before running them.
- If a shared folder is created on a local disk because its real disk was
  not mounted yet, files written in the meantime stay on that local disk,
  hidden underneath once the real disk is mounted.

## Building

Needs Go 1.27 or newer.

```sh
scripts/build.sh          # all binaries for linux/amd64, linux/arm64, windows/amd64 into dist/,
                          # plus FUSE 3 / WinFsp installers (downloaded once, SHA-256 verified)
```

Each `dist/<os>-<arch>/` folder holds the binaries, an `install-deps`
script and its `deps/`. Copy the folder to the target machine. For signed
packages and auto-update see [Packages and updates](#packages-and-updates).

## License

Copyright 2026 Data in Peta. Author: Arpana Shrivastva.

Licensed under the [Apache License, Version 2.0](LICENSE): you may download,
use, change and share the source code and the programs. Anyone who shares
this software or work built from it, as source or as programs, must keep the
[NOTICE](NOTICE) file and give credit to **Data in Peta**.
