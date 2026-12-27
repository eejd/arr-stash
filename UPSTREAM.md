# Local branch: what it carries

Primary upstream: `stashapp/stash` (GitHub fork parent). Secondary upstreams tracked: none.

`local` = upstream release `v0.32.1` + the changes below. Rules: hive-ecosystem
`docs/conventions/HIVE_CODING_AGENT_BASELINE.md`, "Soft forks".

- `develop` mirrors upstream `develop` (fast-forward only, never edited). It keeps upstream's name,
  like the mirrors of the other `arr-*` forks, and takes the place of `main` in the rules.
- `topic/*` (for upstream) and `feature/*` (ours) are cut from an upstream release tag and are the
  only source of upstream PRs.
- Upstream releases are merged into `local` with `--no-ff`; `local` is never rebased. Changes to it
  go through a draft PR.
- Tags `v<base>-local<NN>` are cut on `local`. None yet.

| Change | Branch | Source | Upstream PR |
|---|---|---|---|
| Dedicated FFmpeg for live transcoding (`ffmpeg.live_transcode.ffmpeg_path`) | `feature/live-encoder-2` | Ours, eejd/arr-stash#3 @ `742e444762` | Not submitted |
