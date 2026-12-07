# AWS deployment (EC2)

The whole platform runs on **one EC2 instance** in `us-west-2` (Ubuntu 24.04, `t3.medium`: 2 vCPU, 4 GiB RAM, 4 GiB swap, 40 GB disk). Our course account allows `t3.medium` and `m7i.2xlarge`. We chose `t3.medium` to keep the demo cost low.

```text
                      EC2 instance (security group: 22, 80, 8001-8006 from allowed IPs)
 laptop / JMeter ──▶  Roam website :80 · User :8001   Booking :8002 (+ /ui)   Property :8003   Review :8004   AI :8005   Platform :8006
                      booking-worker ×2 · platform-worker · ai-chair · ai-agent ×4 (parser, matching, risk, fairness)
                      property outbox relay · property ratings consumer · property cache invalidator
                      User/Property client :8007 (loopback only → SSH tunnel)
                      Docker: Kafka 3.8 (KRaft) · MySQL 8.4 · MongoDB 7 · Redis 7   (infra/docker-compose.yml, not exposed)
```

Every process is a `systemd` unit (`airbnb-*`), restarts on failure, starts on boot, and logs to
`/var/log/airbnb/<unit>.log` (optionally shipped to CloudWatch Logs, group `/airbnb-group6`).
The service code and the infrastructure compose file are unchanged; the unit commands are the README run commands.

| File | Runs on | What |
|---|---|---|
| `launch.sh` | laptop | key pair, security group, instance; `allow`, `info`, `stop`/`start`, `down` |
| `bootstrap.sh` | instance (user-data, first boot) | Docker, git clone, then `setup.sh` and `services.sh` |
| `setup.sh` | instance | env file, Python venvs, infra, Kafka topics, MySQL schema 01–05 + seed, Mongo seed (re-runnable) |
| `services.sh` | instance (sudo) | writes and starts the systemd units |
| `ctl.sh` | instance | status, logs, Kafka topics/groups/tail, tokens, stop/start a worker |
| `jmeter/aws_load.jmx` | laptop | property search + booking create → get against the instance |

## 1. Launch (about 10 minutes)

Needs AWS CLI credentials for the account (`aws sts get-caller-identity` works). In AWS Academy, paste the
"AWS Details" credentials into `~/.aws/credentials` and use region `us-west-2`.

```bash
export AWS_REGION=us-west-2
bash deploy/aws/launch.sh up --ollama  # add --profile LabInstanceProfile for CloudWatch
bash deploy/aws/launch.sh info        # IP, SSH command, URLs
ssh -i ~/.ssh/airbnb-group6.pem ubuntu@<ip> tail -f /var/log/airbnb-bootstrap.log   # wait for "bootstrap done"
```

Options: `--type <type>` (`t3.medium` or `m7i.2xlarge` in our course account),
`--branch <name>`, and `--ollama` (installs Ollama and `qwen2.5:3b` so the AI
parser can handle requests that miss the exact-match cache). The AWS demo
uses template explanations (`AI_EXPLAIN_MODE=template`).

Only your current IP is allowed in. For the demo room or a teammate: `bash deploy/aws/launch.sh allow <ip>/32`.
Keep the `.pem` file private; share it only with whoever runs the demo.

## 2. Use it

On the instance (`ssh -i ~/.ssh/airbnb-group6.pem ubuntu@<ip>`, then `cd app`):

```bash
bash deploy/aws/ctl.sh status                       # 18 units + 4 containers + health of every API
bash deploy/aws/ctl.sh token guest-1001             # guest JWT (host-501 → host)
```

Browser (from an allowed IP):

| Page | URL |
|---|---|
| **Roam website (guest + host)** | `http://<ip>/` (login `guest2@example.com` / `host5@example.com`, `Password123!`) |
| Booking console (guest + host) | `http://<ip>:8002/ui` |
| Reviews | `http://<ip>:8004/reviews/ui` |
| AI panel / AI dashboard | `http://<ip>:8005/ai/panel`, `http://<ip>:8005/ai/dashboard` |
| Platform (messages, analytics) | `http://<ip>:8006/platform` |
| API docs | `http://<ip>:8001/docs` … `:8006/docs` |
| User/Property client | `ssh -i ~/.ssh/airbnb-group6.pem -N -L 8007:127.0.0.1:8007 ubuntu@<ip>`, then `http://127.0.0.1:8007` |

The User/Property client only accepts loopback requests by design, so it is reached through the SSH tunnel; it still
runs on the instance and calls the services there.

## 3. Kafka

```bash
bash deploy/aws/ctl.sh topics booking.requested     # all topics, partitions of one
bash deploy/aws/ctl.sh groups                       # consumer groups, partition assignment, lag
bash deploy/aws/ctl.sh tail booking.updated         # live events (key = property_id, partition)
bash deploy/aws/ctl.sh stop booking-worker@2        # partitions move to worker 1; start it again with: start
```

Producers: Booking API (`booking.requested`), Booking worker (`booking.updated`, `property.availability.updated`),
Property outbox relay (`property.*`), Review (`review.*`), Platform (`message.created`), AI API/chair/agents
(`ai.*`, `debate.round.*`). Consumers: `booking-worker`, `booking-status` (WebSocket push), `analytics`,
`property-cache`, `property-rating`, `ai-chair` and `ai-agent-<name>` (one group per agent, so each agent sees
every message). Failed events go to `platform.dlq`.

## 4. Logs

```bash
ls /var/log/airbnb                                  # one file per unit
bash deploy/aws/ctl.sh logs booking-worker-1        # follow one
bash deploy/aws/ctl.sh logs-all                     # follow all
```

With `--profile`: CloudWatch → Log groups → `/airbnb-group6`, one stream per unit.

## 5. JMeter against AWS

```bash
ssh -i ~/.ssh/airbnb-group6.pem ubuntu@<ip> 'cd app && bash deploy/aws/ctl.sh tokens-csv 120' > guest_tokens.csv
jmeter -n -t deploy/aws/jmeter/aws_load.jmx -Jhost=<ip> -Jthreads=25 -Jloops=20 -Jramp=5 \
  -Jtokens=guest_tokens.csv -l aws_results.jtl -e -o aws_report     # open aws_report/index.html
```

Two thread groups run together: anonymous `POST /properties/search` (Redis cache, see the `X-Search-Cache` header)
and guest `POST /bookings/create` (202, or 409 when the dates are already taken) followed by `POST /bookings/get`.
While it runs, `ctl.sh groups` shows `booking-worker` lag rising and draining. Tokens last 12 hours.
Booking allows 120 requests per minute per guest, so 120 tokens keep a 25-thread run under the limit.

## 6. Cost and shutdown

`t3.medium` is about $0.04/hour plus about $3/month for the disk. `launch.sh stop` stops compute billing and keeps
data (the public IP changes on `start`); `launch.sh down` deletes the instance and its data.
