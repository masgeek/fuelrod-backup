# Off-site transfer: push, pull and quota

Move backups to and from rclone remotes.

Part of the [fuelrod-backup docs](../../README.md#documentation).

## Not uploading the same files again

`push` / `sync` skip what the destination already has, in two layers:

- **`PUSH_SKIP_UPLOADED`** (default on): files that the local ledger (`.pushed.json`) shows at this destination with
  the same size are left out before rclone starts. Nothing new means rclone isn't started at all.
- **`PUSH_SKIP_EXISTING`** (default on): rclone runs with `--ignore-existing`, so a name the destination already holds
  is never sent again, even when the remote does not keep modification times (the usual cause of full re-uploads;
  rclone's default check compares size *and* date). Dump names contain their timestamp, so a name is one backup.

`push --dry-run` marks every file `new` or `already uploaded`; `push --force` sends everything again (use it after
wiping a destination). A file whose size changed is uploaded again. To see why rclone itself would re-send a file, run
`rclone copy <BASE_DIR> <remote> --dry-run -vv --include "<name>"`: it prints "Sizes differ" or "Modification times differ".

## `remotes`

List the rclone remotes available on this host with their backend type (`s3`, `drive`, `sftp`, …) and which settings
use each one (`REMOTE`, `PUSH_REMOTE`, `PULL_REMOTE`, `S3_REMOTE`). Names come from `rclone listremotes`, falling back
to the rclone config file when the binary is missing. A setting that points at a remote rclone does not know is
flagged `missing`. Secrets are never shown. Supports `--json`.

- `--config, -c PATH`

## `init sync`

Configure the off-site `sync`/`push` remote without running the full `init` wizard: a guided S3 setup (writes the
rclone remote and the `S3_*` keys) or a generic rclone remote spec (`REMOTE`). `init pull` and `init push` choose
the rclone remotes / folders used by `pull` and `push`. All three merge into the existing config file.

- `--output, -o PATH` — config file to update

## `quota`

Show how much of a remote quota your backups use, and optionally prune the oldest ones. Usage is the total
size of the files under the remote path, compared with a limit you set (`PUSH_QUOTA=50G`); if the provider
reports its own total/used/free (`rclone about`), that is shown too.

- `--remote, -r TEXT` — destination to measure: an rclone remote or a local folder; repeatable (default `PUSH_REMOTE`, then
  `REMOTE` / `S3_*`). Each destination is checked against the quota separately
- `--quota, -q SIZE` — limit such as `500M`, `50G`, `1T` (default: `PUSH_QUOTA`)
- `--prune` — delete the oldest backups until usage is at `--target` percent of the quota (default 90, or
  `PUSH_QUOTA_TARGET`). A backup's dump and manifest are deleted together
- `--keep INT` — newest backups of each database that are never deleted (default 1, or `PUSH_QUOTA_KEEP`);
  if the quota is too small to fit them, pruning stops and the command reports it instead
- `--dry-run, -n` — with `--prune`, show what would be deleted
- `--json` — machine-readable output
- exits 1 while the remote is over quota (and sends the usual failure notification), so cron or a monitor can alert on it

With `PUSH_QUOTA` set, `sync` / `push` enforces the same limit on every destination after the upload (`sync --quota 50G`
overrides it).

```bash
fuelrod-backup quota -r akilimo-bkp:db-backup -q 50G            # report
fuelrod-backup quota -r akilimo-bkp:db-backup -q 50G --prune -n # preview the prune
fuelrod-backup push -q 50G                                      # upload, then prune to fit
```

## `pull`

Download backups from an rclone remote into local storage, in parallel. It expects the layout `sync`
uploads, `<remote>/<engine>/<database>/<files>`, and runs one rclone job per engine/database folder,
with `--parallel` jobs at a time. It never deletes anything locally. A file is downloaded only if it is neither in the
local folder (same size) nor in the **pull history** — a small record of what was already pulled, kept in your config
folder (`pull-history.json`). So if `push` (or you) removes the local copy, the next `pull` does not download it again.

- `--remote, -r TEXT` — source rclone remote, e.g. `akilimo-bkp:db-backup`. Point it at the folder that
  contains the `<engine>/` folders: only `postgres`, `mariadb` and `mssql` folders are pulled, and `pull`
  refuses to run on a directory that has none (use `--engine NAME` to override).
- `PULL_REMOTE` (config) — the remote to pull from by default, so a plain `pull` works (cron-friendly). Order:
  `--remote`, then `PULL_REMOTE`, then `REMOTE` / `S3_*`. `PUSH_REMOTE` is the same for `sync` / `push`.
- `init pull` / `init push` — pick one of your configured rclone remotes (`rclone listremotes`), enter the path
  inside it, and optionally test the connection (`init pull` also accepts a local or network folder). They write `PULL_REMOTE` / `PUSH_REMOTE` to your config file,
  and `init` offers to run them at the end.
- `--rclone PATH` / `RCLONE_CMD` (config) — rclone executable to use when it is not on `PATH`, e.g. `D:/tools/rclone.exe`.
- `--dest PATH` — local destination (default: `BASE_DIR`). On a terminal, when `RESTORE_DIRS` lists other local folders
  and `--dest` is not given, `pull` asks which known folder to fill (or "Another folder…"); rclone remotes are not
  offered. After a pull into a folder `restore` does not know yet it offers to add it to `RESTORE_DIRS`, so `restore`
  and `purge` list it from then on. Scripts, `--json` and `--dry-run` are never asked.
- `--engine, -e` / `--db, -d` — repeatable; only pull these engine / database folders
- `--include, -i GLOB` — repeatable; rclone glob to include, e.g. `*.dump.gz`
- `--exclude, -x GLOB` — repeatable; files that are never downloaded. A glob may match the file name (`*_inc.*`,
  `manifest_*.txt`), its path in the database folder, or the full `engine/database/file` path (`postgres/sonar/*` skips a
  whole database). `PULL_EXCLUDE` in config holds a default list, separated by `|`. Excluded files are also never deleted
  on the server by `--delete-remote`
- `--since INT` — only files modified in the last N days
- `--latest N` — only the newest N backups of each database; **the default is 1** (`PULL_LATEST`, 0 = all). A database backed up incrementally is the exception: when its newest backup is an increment, the full base and every increment since it come along, since each is needed to restore. The decision is made from the server's `manifest.json` alone, so nothing is listed or downloaded for the rest
- `--pick` — choose interactively: all databases or some, then the newest 1 / 3 / all backups or individual files, with the total size shown before anything downloads
- `--transfers N` / `--streams N` — files downloaded at once per folder (`PULL_TRANSFERS`, 4) and connections used for each large file (`PULL_STREAMS`, 8); raise them on a fast link, lower them if the server throttles
- `--parallel, -j INT` — folder jobs at the same time (default 4)
- `--transfers INT` / `--checkers INT` — parallelism inside each job (default 4 / 8)
- `--bwlimit TEXT` — bandwidth limit per job, e.g. `10M`
- `--overwrite` — download everything again, replacing local files (ignores the history)
- `--no-manifest` — do not read `manifest.json` from the server; list its folders instead (see **Manifest** below)
- `--ignore-history` — also fetch files that were pulled before but are no longer in the local folder
- `--delete-remote` / `--no-delete-remote` — after pulling, **delete the files on the server** that are verified to be in
  the local folder with the same size (default `PULL_DELETE_REMOTE`, false). Never touches a file whose download failed
  or that is missing locally, and keeps the database folders themselves. Needs `--yes` (or a prompt in a terminal;
  answering No just skips the deletion and the pull carries on, Ctrl-C aborts); `--dry-run` previews it
- `--keep-remote N` — with `--delete-remote`, leave the newest N backups of each database on the server (default
  `PULL_KEEP_REMOTE`, 0)
- `--verify` — with `--delete-remote`, also compare checksums (`rclone check`) before deleting
- `--yes, -y` — confirm deleting server files without asking
- `--verbose, -v` — show every rclone command (credentials masked) and its log live: each file copied, skipped or
  deleted, plus transfer stats every 5 s. `-vv` adds rclone's debug output and, for `pull`, the per-file decision
  (downloaded / already local / pulled before). In `--json` mode the extra output goes to stderr
- `--dry-run, -n` — show what would be downloaded
- `--json` — machine-readable output; exits 1 if any job fails

```bash
fuelrod-backup pull -r s3:acme-backups/prod -j 6
fuelrod-backup pull -r s3:acme-backups/prod -e postgres -d billing --since 7
fuelrod-backup pull -r akilimo-bkp:db-backup --dest D:/db-backup -j 6
```

## `sync`

Upload backup files to any rclone remote, with optional age-based remote pruning. Local files are
deleted only after a successful upload.

- `--remote, -r TEXT` — destination: an rclone remote (`s3:my-bucket/backups`, `b2:bucket`, `sftp:host:/srv/backups`)
  **or a local folder** (`D:/OneDrive/Backups`, a network share, a USB drive). Repeat it to push to several
  destinations at once; `PUSH_REMOTE` holds the default list, separated by `|`:
  `PUSH_REMOTE=akilimo-bkp:backups|D:/OneDrive/Backups`. Every destination receives the same files, local files are
  deleted only after all uploads succeeded, and one failing destination does not stop the others (exit code 1).
  With several destinations the interactive date/schema selection is skipped. A local destination must be outside
  the backup folder
- `--list-remotes` — list the rclone remotes configured on this host and exit
- `--dry-run, -d` — show plan without uploading
- `--days, -n INT` — prune remote files older than N days. Off by default; the old default of 2 days deleted
  freshly uploaded backups that were older than that, so it now only runs when you ask for it (or use a quota)
- `--include, -i GLOB` — repeatable; glob pattern to include
- `--keep-local` / `--delete-local` — keep or delete the local files after a successful upload (default: `PUSH_DELETE_LOCAL`,
  which is `true`). If you also `pull` into the same folder, keep them: deleted files are downloaded again by the next `pull`
  After deleting local files, folders that became empty are removed too (the backup folder itself stays)
- `--latest, -L INT` — upload only the newest N backups of each database, with their manifests (and the full base of
  any selected incremental dump). Default `PUSH_LATEST=1` (the most recent backup of each database); `0` uploads every file. Only the uploaded files are
  deleted locally.
- `PUSH_REMOTE` (config) — destination(s) to upload to by default, `|`-separated. `push` is an alias of `sync`, and
  `init push` sets it interactively: pick rclone remotes or a local folder (for example your OneDrive folder), and
  add as many as you like (`init` offers it too).
- `--rclone PATH` — rclone executable to use
- `--verbose, -v` — show every rclone command (credentials masked) and its log live: each file copied, skipped or
  deleted, plus transfer stats every 5 s. `-vv` adds rclone's debug output and, for `pull`, the per-file decision
  (downloaded / already local / pulled before). In `--json` mode the extra output goes to stderr
- `--json` — machine-readable output
- `--config, -c PATH`

Backends: any remote rclone supports. Provider-specific flags are applied automatically (Google
Drive gets `--drive-use-trash=false` so pruning does not keep a second copy in the trash; S3 gets
`--s3-provider` when `S3_PROVIDER` is set for MinIO/Wasabi/etc.).

```bash
fuelrod-backup sync --list-remotes
fuelrod-backup sync -r s3:acme-backups/prod --keep-local
```

## `sync`

Upload backups to any rclone remote and prune old files there.

Works with every backend rclone supports: Google Drive, S3, S3-compatible
(MinIO, Wasabi), Backblaze B2, SFTP, Azure Blob, WebDAV. Local files are
deleted only after a successful upload.

Speed: by default `push` sends only the newest backup per database (`PUSH_LATEST`, `--latest N`) and, to be gentle on
providers, caps the upload at **2 MB/s** with 10 API calls per second. On a fast link that cap is almost always the
reason a push is slow: set `PUSH_BWLIMIT=0` (or `--bwlimit 0`) for unlimited, or a figure such as `10M`. Also
`PUSH_TRANSFERS` / `--transfers` (files at once, 4), `PUSH_STREAMS` (connections per large file, 4; S3 multipart) and
`PUSH_TPSLIMIT` (keep it low for Google Drive). `init push` asks for all of these.

**Stopping before a provider does.** `PUSH_MAX_TRANSFER=20G` (or `push --max-transfer 20G`, `0` = no cap) ends a push
once that much data has gone up: rclone does not start a file that would not fit, the files that arrived are recorded
as pushed, and the rest go on the next push (exit 0, with a warning). Every push to a remote also passes
`--drive-stop-on-upload-limit`, so Google Drive's daily upload limit ends the push at once (exit 1) instead of
retrying into an account flag; the files that arrived are still recorded and nothing unconfirmed is deleted locally.

**Folders managed by Google Drive for Desktop or OneDrive.** Right after a write they report a rounded-up size (a
9,733-byte manifest shows as 10,240), which rclone reports as `corrupted on transfer: sizes differ`. With
`LOCAL_IGNORE_SIZE=auto` (the default) copies to or from a plain folder skip the size comparison on Windows and macOS,
where those clients exist, and keep it on Linux; set `true` or `false` to force either (a FUSE mount on Linux can need
`true`). rclone still compares hashes where both sides can give one. For a pull from such a folder, mark it "Available
offline" so files are not downloaded from Google on first read.

## Manifest

A **global index of every backup** is kept at the root of the backup folder: `BASE_DIR/manifest.json`. It lists every
file of every engine (`path`, `size`, `mtime`) and a `fingerprint` of that list. Without it, anything that needs to know
"what is there?" has to walk the folders — on a remote (SFTP, S3, Drive) that is one request per folder, even when nothing
changed.

- `backup` rewrites it after each run (also after the retention cleanup), `push` rewrites it after deleting local files
  and **publishes a fresh copy on every destination** after uploading and pruning, and `quota --prune` and
  `pull --delete-remote` refresh the one they changed.
- After a pull, the local `manifest.json` is rebuilt from the whole local tree, so files that were already there stay
  listed and the server's copy is never copied over it (`MANIFEST=false` turns this off, `--dry-run` writes nothing).
- `pull` reads that one file with a single request. It builds its jobs and file lists from it **without listing any
  folder**, and if the fingerprint is the same as at the end of the last complete, unfiltered pull it stops right there:
  `NOTHING NEW — no folders were listed`.
- A stale or damaged manifest is never trusted blindly: it must parse and match its own fingerprint, a failed download
  makes `pull` list that folder for real and retry, and `pull --no-manifest` always lists.
- Set `MANIFEST=false` to stop writing it. Hidden files (locks, incremental state) and the manifest itself are not listed.
