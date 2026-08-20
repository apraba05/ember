#!/usr/bin/env python3
"""Appeal drafter.

Pops flagged claims off the Redis list the Go audit engine writes to, builds a
prompt that cites the exact NCCI rule plus the CARC/RARC pair the payer would
return, sends it to Bedrock, and pushes the finished document back onto Redis.

Everything here is the code you would run against real infrastructure. The only
difference in this demo is where two URLs point:

    EMBER_REDIS_ADDR       -> the embedded RESP2 queue instead of ElastiCache
    EMBER_BEDROCK_ENDPOINT -> the local InvokeModel stub instead of AWS

Run offline with zero credentials. If langchain-core or boto3 are installed the
real libraries are used; otherwise equivalent stdlib paths keep the demo alive.
"""

import json
import os
import socket
import sys
import time
import urllib.error
import urllib.request

REDIS_ADDR = os.environ.get("EMBER_REDIS_ADDR", "127.0.0.1:6390")
BEDROCK_ENDPOINT = os.environ.get("EMBER_BEDROCK_ENDPOINT", "http://127.0.0.1:8000/bedrock")
MODEL_ID = os.environ.get("EMBER_MODEL_ID", "anthropic.claude-3-5-sonnet-20241022-v2:0")
APPEALS_DIR = os.environ.get("EMBER_APPEALS_DIR", "appeals")
QUEUE_IN = os.environ.get("EMBER_QUEUE_IN", "prebill:flagged")
QUEUE_OUT = os.environ.get("EMBER_QUEUE_OUT", "appeals:drafted")
QUEUE_EVENTS = os.environ.get("EMBER_QUEUE_EVENTS", "worker:events")

MAX_ATTEMPTS = 3


# --------------------------------------------------------------------------
# Redis client: RESP2 over a plain socket, no dependency needed.
# --------------------------------------------------------------------------

class Redis:
    def __init__(self, addr):
        host, port = addr.split(":")
        self.sock = socket.create_connection((host, int(port)), timeout=30)
        self.f = self.sock.makefile("rb")

    def cmd(self, *args):
        out = [b"*%d\r\n" % len(args)]
        for a in args:
            b = str(a).encode()
            out.append(b"$%d\r\n%s\r\n" % (len(b), b))
        self.sock.sendall(b"".join(out))
        return self._read()

    def _read(self):
        line = self.f.readline()
        if not line:
            raise ConnectionError("redis connection closed")
        tag, body = line[:1], line[1:].strip()
        if tag == b"+":
            return body.decode()
        if tag == b"-":
            raise RuntimeError(body.decode())
        if tag == b":":
            return int(body)
        if tag == b"$":
            n = int(body)
            if n == -1:
                return None
            data = self.f.read(n + 2)
            return data[:n].decode()
        if tag == b"*":
            n = int(body)
            if n == -1:
                return None
            return [self._read() for _ in range(n)]
        raise RuntimeError("bad RESP tag %r" % tag)


# --------------------------------------------------------------------------
# Prompt: LangChain when available, a minimal equivalent when it is not.
# --------------------------------------------------------------------------

try:
    from langchain_core.prompts import PromptTemplate
    from langchain_core.runnables import RunnableLambda

    import langchain_core
    CHAIN_IMPL = "langchain-core %s" % langchain_core.__version__
except ImportError:  # offline machine with no wheels available
    CHAIN_IMPL = "builtin-shim"

    class PromptTemplate:
        def __init__(self, template):
            self.template = template

        @classmethod
        def from_template(cls, template):
            return cls(template)

        def format(self, **kwargs):
            return self.template.format(**kwargs)

        def __or__(self, other):
            return RunnableLambda(lambda v: other.invoke(self.format(**v)))

    class RunnableLambda:
        def __init__(self, fn):
            self.fn = fn

        def invoke(self, v):
            return self.fn(v)

        def __or__(self, other):
            return RunnableLambda(lambda v: other.invoke(self.invoke(v)))


SYSTEM_PROMPT = (
    "You are a certified professional coder drafting payer correspondence for a "
    "provider's revenue integrity team. Cite the coding authority and the exact "
    "CARC/RARC pair. Never invent clinical facts that are not in the record."
)

APPEAL_TEMPLATE = PromptTemplate.from_template(
    "Draft payer correspondence for the claim below.\n\n"
    "Document type : {doc_type}\n"
    "Edit tripped  : {rule_title} [{rule_id}]\n"
    "Authority     : {citation}\n"
    "Denial codes  : CARC {carc} ({carc_text}) / RARC {rarc} ({rarc_text})\n"
    "Denied line   : CPT {denied_code} for {amount} USD\n"
    "Remediation   : {remediation}\n\n"
    "Full claim context follows as JSON.\n"
    "<claim_json>{claim_json}</claim_json>\n\n"
    "Produce the finished document only, ready to send."
)


# --------------------------------------------------------------------------
# Bedrock: boto3 when available, otherwise the same HTTP contract over urllib.
# --------------------------------------------------------------------------

class ThrottledError(Exception):
    pass


try:
    import boto3
    from botocore.config import Config as BotoConfig

    _bedrock = boto3.client(
        "bedrock-runtime",
        endpoint_url=BEDROCK_ENDPOINT,
        region_name=os.environ.get("AWS_REGION", "us-east-1"),
        config=BotoConfig(retries={"max_attempts": 1}),
    )
    CLIENT_IMPL = "boto3"

    def _invoke(body):
        try:
            resp = _bedrock.invoke_model(modelId=MODEL_ID, body=json.dumps(body))
            return json.loads(resp["body"].read())
        except Exception as exc:  # surfaced to the retry loop below
            raise ThrottledError(type(exc).__name__)

except ImportError:
    CLIENT_IMPL = "urllib"

    def _invoke(body):
        url = "%s/model/%s/invoke" % (BEDROCK_ENDPOINT.rstrip("/"), MODEL_ID)
        req = urllib.request.Request(
            url,
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            err_type = e.headers.get("x-amzn-ErrorType", "HTTPError %d" % e.code)
            raise ThrottledError(err_type)
        except urllib.error.URLError as e:
            raise ThrottledError(str(e.reason))


def call_bedrock(prompt):
    """One InvokeModel call with the Anthropic messages payload Bedrock expects."""
    body = {
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": 1600,
        "temperature": 0.2,
        "system": SYSTEM_PROMPT,
        "messages": [{"role": "user", "content": prompt}],
    }
    resp = _invoke(body)
    return resp["content"][0]["text"]


def _to_text(value):
    """LangChain hands the next step a PromptValue; the shim hands it a str."""
    return value.to_string() if hasattr(value, "to_string") else value


CHAIN = APPEAL_TEMPLATE | RunnableLambda(_to_text) | RunnableLambda(call_bedrock)


# --------------------------------------------------------------------------
# Fallback: if Bedrock stays down, still hand the biller something usable.
# --------------------------------------------------------------------------

def fallback_document(job):
    f, e = job["finding"], job["encounter"]
    kind = "APPEAL" if job["path"] == "denial" else "PRE-BILL CORRECTION"
    return (
        "%s — DETERMINISTIC TEMPLATE (model unavailable)\n"
        "%s\n"
        "Encounter : %s      Payer: %s\n"
        "Denied line: CPT %s for $%.2f\n"
        "Edit       : %s [%s]\n"
        "Authority  : %s\n"
        "Denial     : CARC %s / RARC %s\n"
        "Action     : %s\n\n"
        "Generated without the language model after %d failed InvokeModel attempts.\n"
        "Content is rule-derived and safe to send, but not narrative.\n"
        % (kind, "=" * 68, e["id"], e["payer"], f["denied_code"], f["amount_at_risk"],
           f["title"], f["rule_id"], f["citation"], f["carc"], f["rarc"],
           f["remediation"], MAX_ATTEMPTS)
    )


# --------------------------------------------------------------------------

def draft(job, r):
    f, e = job["finding"], job["encounter"]
    doc_type = ("Formal appeal letter requesting reconsideration"
                if job["path"] == "denial"
                else "Internal pre-bill correction notice, claim held before submission")

    variables = {
        "doc_type": doc_type,
        "rule_title": f["title"],
        "rule_id": f["rule_id"],
        "citation": f["citation"],
        "carc": f["carc"],
        "carc_text": f["carc_text"],
        "rarc": f["rarc"],
        "rarc_text": f["rarc_text"],
        "denied_code": f["denied_code"],
        "amount": "%.2f" % f["amount_at_risk"],
        "remediation": f["remediation"],
        "claim_json": json.dumps(job, separators=(",", ":")),
    }

    started = time.time()
    text, engine, fallback = None, "langchain+bedrock", False

    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            text = CHAIN.invoke(variables)
            break
        except ThrottledError as exc:
            emit(r, {"type": "retry", "job_id": job["job_id"],
                     "attempt": attempt, "error": str(exc)})
            if attempt == MAX_ATTEMPTS:
                emit(r, {"type": "fallback", "job_id": job["job_id"]})
                text, engine, fallback = fallback_document(job), "template-fallback", True
            else:
                time.sleep(0.4 * (2 ** (attempt - 1)))

    latency_ms = int((time.time() - started) * 1000)

    os.makedirs(APPEALS_DIR, exist_ok=True)
    path = os.path.join(APPEALS_DIR, "%s.txt" % job["job_id"])
    with open(path, "w") as fh:
        fh.write(text)

    doc = {
        "job_id": job["job_id"],
        "kind": "appeal" if job["path"] == "denial" else "notice",
        "encounter": e["id"],
        "payer": e["payer"],
        "rule_id": f["rule_id"],
        "carc": f["carc"],
        "rarc": f["rarc"],
        "amount": f["amount_at_risk"],
        "model": MODEL_ID,
        "engine": engine,
        "latency_ms": latency_ms,
        "attempts": attempt,
        "fallback": fallback,
        "text": text,
        "file": path,
    }
    r.cmd("LPUSH", QUEUE_OUT, json.dumps(doc))
    emit(r, {"type": "drafted", "job_id": job["job_id"], "ms": latency_ms})


def emit(r, event):
    try:
        r.cmd("LPUSH", QUEUE_EVENTS, json.dumps(event))
    except Exception:
        pass


def main():
    r = Redis(REDIS_ADDR)
    emit(r, {"type": "hello", "pid": os.getpid(), "chain": CHAIN_IMPL, "client": CLIENT_IMPL})
    print("appeal worker ready: chain=%s client=%s queue=%s" % (CHAIN_IMPL, CLIENT_IMPL, QUEUE_IN))

    while True:
        item = r.cmd("BRPOP", QUEUE_IN, 2)
        if not item:
            continue
        try:
            draft(json.loads(item[1]), r)
        except Exception as exc:
            print("draft failed: %s: %s" % (type(exc).__name__, exc), file=sys.stderr)


if __name__ == "__main__":
    try:
        main()
    except (ConnectionError, OSError) as exc:
        print("redis unavailable: %s" % exc, file=sys.stderr)
        sys.exit(1)
