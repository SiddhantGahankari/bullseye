# Deploying with Docker (one server)

`docker-compose.yml` runs the whole pipeline from [local-run.md](local-run.md)
(option A, real Bigtable and BigQuery) as five containers:

| Service | Image | Port |
| --- | --- | --- |
| `kafka` | `apache/kafka:4.1.0`, KRaft, single node | internal only |
| `ingestion` | `bullseye-app` | none |
| `flink` | `bullseye-flink` (JDK 17 + connector jars) | none |
| `serving` | `bullseye-app` | 8000, internal only |
| `dashboard` | `bullseye-app` | **8501, published on 0.0.0.0** |

Start order: Kafka healthy → ingestion (creates the topics) → Flink; serving
healthy → dashboard. Every service restarts `unless-stopped`.

## 1. One-time setup on the server

Needs Docker Engine with the compose plugin.

```bash
cp .env.example .env          # fill in Alpaca keys, BIGTABLE_*, BIGQUERY_*
mkdir -p secrets
# copy the service-account JSON key to secrets/gcp-key.json (or set GCP_KEY_FILE)
chmod 600 secrets/gcp-key.json
```

**If your org blocks key creation** (`iam.disableServiceAccountKeyCreation`), use
your own Application Default Credentials file instead. On the server:

```bash
gcloud auth application-default login --no-launch-browser
# optional: act as a service account instead of your full user rights
#   add --impersonate-service-account=<sa>@<project>.iam.gserviceaccount.com
```

Then in `.env`: `GCP_KEY_FILE=/home/<you>/.config/gcloud/application_default_credentials.json`.
Compose mounts it the same way; Google's client libraries accept either file type.

The service account needs Bigtable read/write on the instance and BigQuery data
editor + job user on the dataset. The key is mounted read-only at runtime and is
excluded from images by `.dockerignore`. Do not set `BIGTABLE_EMULATOR_HOST` in
`.env`. The BigQuery tables and Bigtable instance must already exist (step 3a of
local-run.md).

`ALPACA_FEED_URL` in `.env` picks the feed: `.../v2/iex` for real trades in
market hours, `.../v2/test` for the FAKEPACA test trade. **Alpaca allows one
stream connection per account**, so stop any local `run_ingestion.py` using the
same keys, or ingestion loops on `connection limit exceeded`.

## 2. Run

```bash
docker compose up -d --build
docker compose ps                    # kafka, serving, dashboard should be "healthy"
docker compose logs -f flink         # look for "stored <SYMBOL> @ ..."
docker compose exec serving python -c "import urllib.request;print(urllib.request.urlopen('http://localhost:8000/ready').read())"
```

After changing `.env`: `docker compose up -d` (recreates changed services).
After changing code: `docker compose up -d --build`. Stop: `docker compose down`
(add `-v` to also delete Kafka data and Flink checkpoints).

## 3. Open port 8501

Compose already binds `0.0.0.0:8501`, so the server's firewall is the only
thing left. Open just that port.

Ubuntu/Debian (ufw):

```bash
sudo ufw allow 8501/tcp
sudo ufw status
```

RHEL/Rocky/Fedora (firewalld):

```bash
sudo firewall-cmd --permanent --add-port=8501/tcp
sudo firewall-cmd --reload
```

Note: ports Docker publishes skip ufw's rules (Docker writes its own iptables
rules), so 8501 may be reachable even before `ufw allow`. That also means
anything else you publish is public, which is why serving and Kafka have no
`ports:`.

Then from another machine: `http://<server-ip-or-hostname>:8501`.

**Ask campus IT first.** Campus networks usually have a perimeter firewall,
and many only allow inbound traffic from the campus network or VPN. Ask them
to allow TCP 8501 to the server (and from which networks), and whether they
prefer it behind their reverse proxy on 443 instead. The dashboard has no
login, so anyone who can reach the port can see it.
