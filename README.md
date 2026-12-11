# openface-seeder-status

A live status page for an [OpenFace](https://openface.co) seeder node.

OpenFace keeps open models and datasets alive by spreading them across volunteer
BitTorrent seeders. The official seeder is a headless container with only a log
to look at. This project gives it a page you can check from your phone: what your
node is holding, how fast it's downloading and uploading, which archives are
endangered, and what the wider swarm looks like.

![Desktop view](docs/desktop.png)

<details>
<summary>Phone view</summary>

<img src="docs/mobile.png" width="360" alt="Phone view">
</details>

## What it shows

- **Storage**: data on disk compared with your pledged `STORAGE_BUDGET`, the part adopted but not yet downloaded, and an ETA at the current speed.
- **Traffic**: live download and upload rates, totals, upload ratio and a 30-minute sparkline.
- **Throughput chart**: 1 hour, 24 hours or 7 days. History is stored on disk, so it survives restarts and seeder updates.
- **Archives**: progress, speed, peers and time left for each archive, plus its network-wide seeder count and health (endangered, vulnerable or immortal) from openface.co. Archives whose upstream `.torrent` is broken are flagged as **Blocked**. Small config and README slices are grouped into one line.
- **Activity**: adoptions, completions, rebalances and errors from the seeder log.
- **Swarm**: totals from the openface.co catalog, and your node's share of everything verified.

It's a single Python file with no dependencies beyond the standard library. It
only makes read-only requests to the Docker API, and the page refreshes every
5 seconds.

## Requirements

- An OpenFace seeder running in Docker. Any `ghcr.io/openface-ai/openface-seeder` setup works, including the one-line command from openface.co.
- Either Docker, or Python 3.10 or newer plus membership in the `docker` group.

## Install with Docker

If you started the seeder with the command from openface.co, which uses the
named volume `openface-data`:

```bash
docker run -d --name openface-seeder-status --restart unless-stopped \
  -p 8642:8642 \
  -v /var/run/docker.sock:/var/run/docker.sock:ro \
  -v openface-data:/data:ro \
  -v openface-status-state:/state \
  ghcr.io/joeglenn/openface-seeder-status:latest
```

Then open `http://<your-host>:8642`.

If the seeder keeps its data in a host folder, such as `-v /mnt/openface:/data`,
mount that same folder: `-v /mnt/openface:/data:ro`. If your seeder container
isn't called `openface-seeder`, add `-e OFS_CONTAINER=<name>`.

A [`compose.yaml`](compose.yaml) is included as well.

## Install without Docker (Python + systemd)

```bash
git clone https://github.com/joeglenn/openface-seeder-status ~/openface-seeder-status
python3 ~/openface-seeder-status/openface_seeder_status.py --bind 0.0.0.0
```

To run it as a service, see [`systemd/openface-seeder-status.service`](systemd/openface-seeder-status.service).

In this mode the page finds the seeder's data folder from the container's mount.
That works for host folders (`-v /mnt/openface:/data`). Named Docker volumes live
under `/var/lib/docker`, which normal users can't read, so for those either use
the Docker install or pass `--data-dir`.

## Configuration

Every option can be set as a flag or as an environment variable.

| Flag | Env | Default | |
|---|---|---|---|
| `--container` | `OFS_CONTAINER` | `openface-seeder` | Seeder container name |
| `--bind` | `OFS_BIND` | `127.0.0.1` (Docker image: `0.0.0.0`) | Listen address |
| `--port` | `OFS_PORT` | `8642` | Listen port |
| `--title` | `OFS_TITLE` | Docker host name | Name shown at the top of the page |
| `--data-dir` | `OFS_DATA_DIR` | auto | Seeder data folder as seen by this process |
| `--state-dir` | `OFS_STATE_DIR` | `~/.local/state/openface-seeder-status` (Docker image: `/state`) | Where traffic history is kept |
| `--budget` | `OFS_BUDGET` | read from the seeder | Override the pledged size, e.g. `2TB` |
| `--api` | `OFS_API` | the seeder's `OPENFACE_API` | OpenFace catalog URL |
| `--docker-host` | `DOCKER_HOST` | `unix:///var/run/docker.sock` | Docker endpoint (`unix://` or `tcp://`) |
| `--network-interval` | `OFS_NETWORK_INTERVAL` | `600` | Seconds between openface.co polls |

## Security notes

- **Docker socket access is root-equivalent.** This tool only sends `GET`
  requests: container inspect, logs, stats and `/info`. But anything that can
  reach the socket could do more, and mounting it with `:ro` doesn't restrict
  the API. To lock it down, put a socket proxy in front that allows only
  read-only container endpoints, and point `DOCKER_HOST` at it:

  ```bash
  docker run -d --name dockerproxy --restart unless-stopped \
    -v /var/run/docker.sock:/var/run/docker.sock:ro \
    -e CONTAINERS=1 -e INFO=1 -e POST=0 \
    ghcr.io/tecnativa/docker-socket-proxy
  # then run the status page with: --link dockerproxy -e DOCKER_HOST=tcp://dockerproxy:2375
  # (and without the docker.sock mount)
  ```

- **The page has no login.** It's read-only, but it shows what your node seeds,
  your traffic and your node ID. Keep it on your LAN or a VPN such as Tailscale
  rather than forwarding the port to the internet. The script defaults to
  `127.0.0.1` for this reason.
- The page loads nothing from third parties. Fonts are bundled.

## How it works

- **Seeder log** (`/containers/<name>/logs?follow=1`): per-archive progress, completions, errors and the budget.
- **Docker stats stream**: the container's network byte counters, which give the download and upload rates. These count all of the container's traffic, including protocol overhead.
- **`seeder_state.json`** in the data folder: the list of adopted archives and slices.
- **openface.co API** (`/api/v1/stats`, `/api/v1/repos/...`): network-wide seeder counts and health, polled every 10 minutes for archives over 50 MB.

The seeder log format isn't a stable API. If an OpenFace update changes it,
please open an issue.

## Development

```bash
python3 -m unittest discover -s tests -v
python3 openface_seeder_status.py --bind 0.0.0.0 --port 8643
```

## License

Copyright 2026 Joe Glenn. Licensed under the [Apache License 2.0](LICENSE).

Bundled fonts: [Geist and Geist Mono](https://github.com/vercel/geist-font) and
[Instrument Serif](https://github.com/Instrument/instrument-serif), under the SIL
Open Font License 1.1 (see `static/fonts/`).

This project isn't affiliated with OpenFace.
