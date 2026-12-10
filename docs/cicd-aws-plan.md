# CI/CD and AWS plan for semantic-music-pipeline

Dec 10, 2026 · @Joppe

The goal is one small service, `platform/session_api`, tested on every push and deployed to AWS automatically from main. The full Kafka, Flink, Milvus and Neo4j stack stays local.

## How to run this with Claude Code

Save this file as `docs/cicd-aws-plan.md`, then start each session with:

> Read docs/cicd-aws-plan.md and CLAUDE.md. Do Stage N only.
> Propose your changes first and wait for my OK.
> Explain each file in plain words before writing it.
> Stop at the review gate and quiz me on the gate questions, one at a time.

Rules for every stage:

- Work on a branch and open a pull request. One stage per session.
- Leave `thesis_src/` and application logic alone, except for the config fix in Stage 2.
- Never commit credentials. Never create, change or delete AWS resources without explicit approval.
- Don't merge until Joppe can answer the gate questions without looking.

## Stage 1: CI with GitHub Actions

CI can start today: 122 of the repo's 223 tests pass in about one second with no services running. The other 101 need the live stack. Both numbers were measured on commit of 24 November with Python 3.12.

### Tasks

- [ ] Register an `integration` marker in `pytest.ini`.
- [ ] Mark these 15 files entirely: `tests/test_stage` 2, 3, 4, 7, 8, 9, 10, 11, 12, 14, 15b, both stage 16 files, `test_uc81_e2e.py` and `test_uc83_proactive_service.py`.
- [ ] Mark single tests in the 3 mixed files: `test_run_pipeline_smoke`, `test_recommend_batch_writes_valid_rows`, and 5 of the 6 in `test_stage15d_ttl.py`.
- [ ] Add `requirements-ci.txt` without torch or CLAP, which the fast tests don't need.
- [ ] Install in two steps: everything with `pymilvus==2.4.9` and `setuptools<81`, then `pip install -U environs`. A single install fails because their pins conflict.
- [ ] Add `ruff.toml` with only the E9 and F rules, and pin ruff 0.17.6. Fix the 12 findings (11 unused imports, 1 unused variable).
- [ ] Add `.github/workflows/ci.yml`, running on pull requests and pushes to main: checkout, Python 3.12 with pip cache, install, ruff, then `pytest -m "not integration"`.
- [ ] Set dummy `POSTGRES_DB`, `POSTGRES_USER` and `POSTGRES_PASSWORD` in the workflow. Several modules read them at import and crash without them.
- [ ] Correct the README, which says 215 tests, and add the CI badge.

Don't run `ruff format` on the repo: it would rewrite 88 files and bury the real change.

### Done when

- CI reports 122 passed and 101 deselected.
- A deliberately broken test on a branch turns the check red.
- Branch protection on main requires the check.

### Review gate

1. What starts this workflow, and where does it run?
2. Why are 101 tests skipped, and what risk does that leave?
3. What is the difference between a unit and an integration test in this repo?

## Stage 2: Docker image for the Session API

The Session API is the right thing to deploy because Redis is the only service it talks to. It used about 60 MB of memory in a local run and needs only the `session_api` and `streaming` folders.

### Tasks

- [ ] Fix `platform/streaming/config.py`: use `os.environ.get` for the three Postgres values, with the same defaults as `docker-compose.yml`. Today the API crashes with `KeyError: 'POSTGRES_DB'` even though it never uses Postgres.
- [ ] Add `platform/session_api/Dockerfile`: python:3.12-slim, pinned requirements, only the two folders, non-root user, health check on `/health`.
- [ ] Add a `.dockerignore` so `.env`, `.git` and data never enter the image.
- [ ] Export a few real sessions from the local stack to `deploy/demo_sessions.json`, with a small script that loads them into Redis without expiry.
- [ ] Add `deploy/docker-compose.demo.yml` with the API and Redis. Redis must not publish a port.
- [ ] Extend CI: build the image, start the demo compose file, load the data, then check `/health` and one `/sessions/{id}/recommendations` call.

### Done when

One command starts the demo locally and the same check passes in CI.

### Review gate

1. What is the difference between an image and a container?
2. Why copy requirements before the code in the Dockerfile?
3. Why did an API that only needs Redis crash without Postgres settings?

## Stage 3: publish the image

Every merge to main that passes CI produces one image, tagged with its commit. This is the delivery half of CD.

### Tasks

- [ ] Add a publish job that needs the test job and runs only on main.
- [ ] Push to `ghcr.io/jchergu/session-api`, tagged with the commit SHA and `latest`.
- [ ] Log in with the built-in `GITHUB_TOKEN`, giving only this job `packages: write`.
- [ ] Make the package public so the server can pull it without a password.

### Done when

The image can be pulled and run on a machine that has never seen the repo.

### Review gate

1. Why deploy by commit SHA and not `latest`?
2. What stops a pull request from publishing an image?

## Stage 4: AWS setup, done by hand once

Use one t3.micro EC2 server (a small rented Linux machine) in Frankfurt, eu-central-1. It should cost about $13 a month: roughly $9 server, $3.65 public IP address and $1 disk. The $100 sign-up credit covers six months of that.

Joppe does this stage in the AWS console. Claude Code explains and checks, but doesn't hold AWS keys.

### Tasks

- [ ] Open a new account on the Free plan. Credits are only for people who have never had an AWS account.
- [ ] Turn on MFA for the root user, then create a separate admin user for daily work.
- [ ] Create an AWS Budgets alert at $5 and $15 before launching anything.
- [ ] Launch t3.micro with Amazon Linux 2023 and an 8 GB disk. Allow inbound port 80 only, with no SSH.
- [ ] Attach an IAM role with `AmazonSSMManagedInstanceCore`. Systems Manager (SSM) then gives shell access without SSH keys.
- [ ] Install Docker and the Compose plugin through an SSM session, and start the demo once by hand.
- [ ] Write every step into `docs/deploy-aws.md`.

### Done when

`/health` answers on the public address from a phone on mobile data.

### Review gate

1. What is an IAM role, and how is it different from a user with keys?
2. Why is it safer to have no SSH port open?
3. What on this server costs money, and what happens when the credits run out?

## Stage 5: automatic deploy

A merge to main updates the server with no AWS password stored in GitHub. GitHub proves its identity to AWS with a short-lived token (OIDC).

### Tasks

- [ ] Add GitHub as an OIDC provider in IAM: URL `https://token.actions.githubusercontent.com`, audience `sts.amazonaws.com`.
- [ ] Create a deploy role that trusts only this repo's main branch. Check the token's `sub` format first, because repos created after 15 July 2026 include numeric IDs.
- [ ] Allow that role only to send SSM commands to this one server and read the result.
- [ ] Add a deploy job after publish: get AWS credentials, send the SSM command to pull the new SHA and restart, then wait for the result.
- [ ] Call `/health` after the deploy. If it fails, restart the previous SHA and fail the job.
- [ ] Add a concurrency group so two deploys can't overlap.

### Done when

- A small visible change goes live after a merge, with no manual step.
- A deliberately broken image rolls back by itself.

### Review gate

1. Walk through what happens between `git push` and the new version being live.
2. Why OIDC and not an AWS key saved as a GitHub secret?
3. What downtime does this deploy have, and how would you remove it?

## Free alternatives to AWS

AWS comes first because job ads ask for it by name. Google Cloud Run is the best fallback if AWS refuses the credits, and the best permanent home when they end.

| Option | Free allowance | Catch | Use it when |
|---|---|---|---|
| AWS EC2, Free plan | $100 credit, up to $200 | Ends after 6 months or when credits run out | First choice |
| Google Cloud Run + Upstash Redis | 2M requests and 180,000 vCPU-seconds a month; Redis 256 MB and 500K commands | Needs a billing account; first request after idle is slow | AWS credits refused or finished |
| Oracle Cloud server | Arm server, 2 OCPUs and 12 GB | Idle servers can be reclaimed; images must support Arm | You want to run more of the stack |
| Render | 750 hours a month, 512 MB | Sleeps after 15 minutes; waking takes about a minute | You need a link in 20 minutes |

Stages 1 to 3 are the same for every option, and cost nothing on a public repo. Only Stages 4 and 5 change.

Moving to Upstash needs one code change: the API connects to Redis with only a host and port, so it needs password and TLS settings.

Skip these:

- AWS App Runner: closed to new customers since 30 April 2026, though many tutorials still recommend it.
- ECS Express Mode: its replacement, but it adds a load balancer that costs more than this demo needs.
- Managed Kafka, Flink or Kubernetes: expensive, and hard to defend in an interview for one small API.
- Fly.io: no free tier for new accounts.

## Stage 6: README and CV

Add each CV line only when its stage is finished and the gate questions are answered.

- [ ] README: CI badge, live link, a simple diagram of push to deploy, and what is and isn't deployed.
- [ ] README and CLAUDE.md: say plainly that the live demo serves recommendations computed earlier by the local pipeline.
- [ ] CV and LinkedIn: add the lines below.

| After | Line for the CV |
|---|---|
| Stage 1 | Set up CI with GitHub Actions, running 122 automated tests and linting on every push |
| Stage 3 | Containerised a FastAPI service and published versioned Docker images from CI |
| Stage 5 | Deployed the service to AWS EC2 with automated, keyless deploys (OIDC, SSM) and health-check rollback |

Don't write "deployed the pipeline on AWS". Only the Session API is there, and an interviewer will ask.

## Later, if there is time

- [ ] Run the Session API integration tests in CI with real Redis and Kafka containers.
- [ ] Rebuild the AWS setup in Terraform, so one command creates or deletes it.
- [ ] Put a reminder for early June 2027 to move to Cloud Run before the AWS Free plan ends.

## Sources

Prices and limits were checked on 10 December 2026. The monthly AWS cost is an estimate from list prices.

- AWS Free Tier FAQ: credits, plan end and eligibility
- EC2 Free Tier instance types
- t3.micro price in Frankfurt and AWS public IP charge
- App Runner availability change
- GitHub OIDC with AWS
- GitHub Actions billing and Packages billing
- Free hosting limits compared, November 2026
- Upstash Redis pricing
