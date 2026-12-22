# rclone-sync-runner

Automated rclone sync runner using GitHub Actions. Transfers data between configured remotes with per-backend tuning profiles and writes logs and reports to a separate private repository.

## Configuration

Set the following repository secrets under **Settings → Secrets and variables → Actions**:

- `RCLONE_CONFIG_B64` — base64-encoded `rclone.conf`
- `JOBS_CONFIG_B64` — base64-encoded JSON array of transfer jobs (`id`, `src`, `dst`, `mode`, `dry_run`, `check_size`, `extra_flags`)
- `REPORTS_REPO` — target private repository (`owner/repo`)
- `REPORTS_TOKEN` — token with write access to `REPORTS_REPO`

## Backends

Backend tuning profiles live in [`profiles.json`](profiles.json) (`b2`, `drive`, `dropbox`, `onedrive`, `pcloud`, `mega`, `s3`, `sftp`, `webdav`, `ftp`, `local`).

## Usage

Trigger manually from the **Actions** tab (`workflow_dispatch`) or adjust the schedule in [`.github/workflows/sync.yml`](.github/workflows/sync.yml).
