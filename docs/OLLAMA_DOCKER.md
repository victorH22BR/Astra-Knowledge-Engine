# Ollama connectivity from Docker

## Network diagnosis

The Astra Compose network is explicitly pinned to `172.21.0.0/16`, with host-side bridge gateway `172.21.0.1`. Compose maps `host.docker.internal` directly to that address. The backend calls Ollama at `http://host.docker.internal:11434/api/version`.

The previous implicit `host-gateway` mapping resolved to Docker's default bridge gateway, `172.17.0.1`. Ollama was bound only to `172.17.0.1:11434`, while the backend runs on the separate Astra bridge. On this host, Ollama responds to a host request on `172.17.0.1`; there is no listener on `172.21.0.1` until the service is reconfigured. A container-side Python probe to both current addresses timed out, so the existing mapping did not provide a working container-to-host route. This evidence does not establish that the firewall is the cause; do not disable or flush firewall rules.

The fix uses the Astra bridge gateway as the single explicit host endpoint: pin the Compose bridge subnet, map `host.docker.internal` to `172.21.0.1`, and configure Ollama to listen on `172.21.0.1` instead of `172.17.0.1`. The selected subnet was checked against the Docker networks present during implementation. If that subnet conflicts with another network on a different host, choose a free subnet and gateway and update both the Compose IPAM/mapping and the systemd `OLLAMA_HOST` address together.

## Required host systemd drop-in

Host systemd configuration is not changed by the Astra project. After reviewing the change, edit `/etc/systemd/system/ollama.service.d/override.conf` to contain:

```ini
[Unit]
After=docker.service

[Service]
Environment=
Environment="OLLAMA_MODELS=/mnt/jogos/AI/models"
Environment="OLLAMA_HOST=172.21.0.1:11434"
```

`OLLAMA_MODELS` remains exactly `/mnt/jogos/AI/models`. No model files or model directory permissions are changed or mounted into Astra containers.

Apply the reviewed drop-in and restart Ollama:

```sh
sudoedit /etc/systemd/system/ollama.service.d/override.conf
sudo systemctl daemon-reload
sudo systemctl restart ollama.service
systemctl is-active ollama.service
ss -ltn '( sport = :11434 )'
python3 -c 'import urllib.request; print(urllib.request.urlopen("http://172.21.0.1:11434/api/version", timeout=3).read().decode())'
```

The listener should show `172.21.0.1:11434`, and the host Python request should return Ollama's JSON version response. If the host request fails, do not start changing firewall rules speculatively; inspect Ollama's journal and the host's network/firewall policy first.

## Compose rollout and connectivity test

Validate the resolved settings before restarting containers:

```sh
docker compose --env-file /mnt/jogos/AI/.env config
```

The backend's `extra_hosts` must resolve `host.docker.internal` to `172.21.0.1`, and `ASTRA_OLLAMA_URL` must be `http://host.docker.internal:11434`. Compose keeps the existing SQLite, Qdrant, knowledge, document, log, cache, and backup bind mounts unchanged.

Rebuild and recreate only the backend after the host listener has been applied:

```sh
docker compose --env-file /mnt/jogos/AI/.env build backend
docker compose --env-file /mnt/jogos/AI/.env up -d backend
```

Run a real HTTP probe from the backend container using its existing Python runtime (no `curl` or `ip` package is needed):

```sh
docker compose --env-file /mnt/jogos/AI/.env exec backend python -c 'import json, os, urllib.request; url=os.environ["ASTRA_OLLAMA_URL"].rstrip("/") + "/api/version"; response=urllib.request.urlopen(url, timeout=3); data=json.load(response); print("HTTP", response.status, "Ollama version", data["version"])'
```

The probe passes only when it prints HTTP 200 and Ollama's version. Then verify the application contract:

```sh
python3 -c 'import json, urllib.request; data=json.load(urllib.request.urlopen("http://127.0.0.1:8000/api/health", timeout=5)); print(json.dumps(data["services"], indent=2))'
```

The Ollama service check remains non-fatal: if Ollama is unavailable, the backend starts normally and `/api/health` reports `status: "degraded"` with Ollama down.
