# AGENTS.md

Instructions for AI coding agents, and a quick start for people.

Watches JSON-lines logs uploaded to S3 and sends one alert per file when something looks wrong. Runs on AWS Lambda.

## Set up and check

```bash
pip install boto3 pytest pyyaml
python -m pytest tests/ -q
sam validate --lint   # only if you changed template.yaml
```

All tests run locally with fake AWS services. No AWS account, credentials or network are needed. Never deploy as part of a change.

## Where things are

- `src/app.py`: reading, detection, alerts and metrics
- `template.yaml`: all AWS resources and settings
- `scripts/generate_sample_logs.py`: makes sample logs
- `tests/test_app.py`: the tests

## Rules for this project

- One bad line must never stop the rest of the file. Count it and carry on.
- Read files line by line. They can be large.
- A file produces at most one alert email.
- S3 can deliver the same event more than once, so handling it twice must be safe.
- New limits belong in environment variables, with a default in `template.yaml` and a line in the README.

## Pull requests

- Fix one issue per pull request, and keep the change small.
- Start with a test that fails, then fix the code. The test should pass afterwards.
- Run every check above and say in the pull request what you ran and what happened. If something fails, say so.
- Link the issue, for example `Fixes #1`, and explain in plain words what was wrong and why the change fixes it.
- Don't reformat code you didn't change, add dependencies without a reason, or weaken a test to make it pass.
- Never commit keys, tokens or personal data. Use made-up values in tests.

Good places to start: [issues labelled `agent-friendly`](https://github.com/Sanjays2402/realtime-log-monitor/issues?q=is%3Aissue+is%3Aopen+label%3Aagent-friendly). Each one says when the work counts as done.
