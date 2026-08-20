# Pre-Bill NCCI Audit Engine + Agentic Appeal Drafter

Pre-bill audit of encounters against coding standards + automated denial appeals with CARC/RARC analysis and appeal letter generation.

**Live demo:** https://ember.ashanpraba.com

The demo runs entirely in the browser against seeded data — no API keys,
no accounts, and no external services required.

## Stack

- Go
- Python
- Redis
- LangChain
- Bedrock
- Terraform
- Helm
- ArgoCD

## How it works

- Write a small JSON ruleset: 5-10 NCCI edit pairs, modifier requirements, and CPT/ICD mismatches.
- A Go service that ingests synthetic encounter JSON, runs it against the ruleset, flags violations with mock CARC/RARC-style codes, and pushes flagged records into a Redis list.
- Write a Python LangChain script that pops flagged claims from Redis, calls Bedrock with a prompt referencing the specific denial code + rule citation, and outputs a draft appeal letter.
- A minimal Helm chart + ArgoCD Application manifest for the Go audit service, and a short Terraform file provisioning an S3 bucket for storing generated appeals — shown as code, not necessarily live-deployed.
- Write a CLI/Makefile target that runs the full loop end-to-end (audit -> Redis -> appeal -> saved file) and produces clean terminal output for the recording.

## Running locally

```bash
cd src
bash run.sh
```

Then open the printed URL. A prebuilt static version of the UI lives in
`src/web/` and can be opened directly with no server.
