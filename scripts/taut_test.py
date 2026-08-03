"""Verifies every taut layer newsagg actually exercises, against taut's own
per-request ground truth (`response.taut_metrics`, one of the two shapes
taut's HTTP proxy returns per docs/integration.md), not latency guessing.

Talks to taut's HTTP endpoint directly with raw httpx — deliberately
bypassing newsagg/core/llm.py's openai-SDK client, because the openai SDK
parses the response into its own typed model and drops the taut_metrics
field entirely. This still sends the exact request shape newsagg sends
(same message roles/ordering, same X-Taut-Namespace header), so it's
testing the real wire contract, just with visibility the app itself
doesn't need at runtime.

Layers covered, and what "pass" means for each:

  semantic_cache   — repeat call (same system/context/user/namespace) hits
                     the cache; varying context OR namespace correctly
                     misses (this is the false-positive bug fixed earlier
                     in core/llm.py — verified here against taut's own
                     `cache_hit` field, not inferred from timing).
  tiered_routing   — expected INERT: newsagg always sends an explicit
                     model, so taut's classifier never engages
                     (`applied: false`, `reason: client_override`). This
                     confirms the finding behind removing TAUT_ROUTING_TIERS
                     from docker-compose.yml — not a bug, just documented.
  prefix_alignment — expected always applied; Anthropic-routed calls
                     additionally get `cache_control` stamped
                     (`details.provider == "anthropic"`).
  compression      — expected NOT applied for newsagg's prose-shaped
                     payloads (targets JSON-array-of-objects, which we
                     don't send).
  context_guard    — a normal-size request passes; a deliberately oversized
                     one 400s with `context_length_exceeded` (proven against
                     ollama/qwen2.5:7b's real 32768-token limit, not assumed).

Usage:
    python scripts/taut_test.py
    python scripts/taut_test.py --taut-url http://localhost:8000
"""
import argparse
import asyncio
import json
import uuid

import httpx

# taut's semantic cache is an in-memory, long-lived process — it is NOT
# reset between runs of this script. Every namespace/context below is
# suffixed with a per-run id so re-running the script never gets stale
# hits from a previous run (which otherwise silently turns every "expect
# miss" scenario into a false hit, since the exact same content+namespace
# was already cached last time).
RUN_ID = uuid.uuid4().hex[:8]

SYSTEM = "You are a factual assistant. Answer in one sentence."
CONTEXT_A = f"Context: The sky is blue due to Rayleigh scattering. (run {RUN_ID})"
USER_Q = "Why is the sky blue?"
ANTHROPIC_MODEL = "anthropic/claude-haiku-4-5-20251001"
OLLAMA_MODEL = "ollama/qwen2.5:7b"


def _ns(label: str) -> str:
    return f"taut-test-{RUN_ID}-{label}"

PASS, FAIL = "PASS", "FAIL"
_results: list[tuple[str, str, str]] = []  # (scenario, verdict, detail)


def _record(scenario: str, ok: bool, detail: str) -> None:
    _results.append((scenario, PASS if ok else FAIL, detail))
    print(f"  [{PASS if ok else FAIL}] {scenario}: {detail}")


async def _call(client: httpx.AsyncClient, taut_url: str, *, model: str, namespace: str,
                 context: str, user: str = USER_Q) -> dict:
    resp = await client.post(
        f"{taut_url}/v1/chat/completions",
        json={
            "model": model,
            "messages": [
                {"role": "system", "content": SYSTEM},
                {"role": "user", "content": context},
                {"role": "user", "content": user},
            ],
        },
        headers={"X-Taut-Namespace": namespace},
        timeout=60.0,
    )
    return resp.json()


def _layer(body: dict, name: str) -> dict:
    for layer in body.get("taut_metrics", {}).get("layers", []):
        if layer["layer_name"] == name:
            return layer
    return {}


async def test_semantic_cache(client: httpx.AsyncClient, taut_url: str) -> None:
    print("\n=== semantic_cache ===")

    # A: identical call repeated -> miss then hits.
    ns = _ns("cache-repeat")
    first = await _call(client, taut_url, model=ANTHROPIC_MODEL, namespace=ns, context=CONTEXT_A)
    repeat = await _call(client, taut_url, model=ANTHROPIC_MODEL, namespace=ns, context=CONTEXT_A)
    _record("repeat call: first is a miss", not first.get("taut_metrics", {}).get("cache_hit"),
             f"cache_hit={first.get('taut_metrics', {}).get('cache_hit')}")
    _record("repeat call: second hits", repeat.get("taut_metrics", {}).get("cache_hit") is True,
             f"cache_hit={repeat.get('taut_metrics', {}).get('cache_hit')}")

    # B: same namespace, different context each call -> must not hit.
    ns = _ns("cache-context-varies")
    results = [
        await _call(client, taut_url, model=ANTHROPIC_MODEL, namespace=ns, context=f"Context: fact {i} (run {RUN_ID}).")
        for i in range(3)
    ]
    hits = [r.get("taut_metrics", {}).get("cache_hit") for r in results]
    _record("varying context never hits", not any(hits), f"cache_hit per call={hits}")

    # C: identical content, different namespace each call -> must not hit.
    results = [
        await _call(client, taut_url, model=ANTHROPIC_MODEL, namespace=_ns(f"cache-ns-{i}"), context=CONTEXT_A)
        for i in range(3)
    ]
    hits = [r.get("taut_metrics", {}).get("cache_hit") for r in results]
    _record("varying namespace never hits", not any(hits), f"cache_hit per call={hits}")


async def test_tiered_routing(client: httpx.AsyncClient, taut_url: str) -> None:
    print("\n=== tiered_routing (expected inert — newsagg always sends an explicit model) ===")
    body = await _call(client, taut_url, model=ANTHROPIC_MODEL, namespace=_ns("routing"), context=CONTEXT_A)
    layer = _layer(body, "tiered_routing")
    ok = layer.get("applied") is False and layer.get("details", {}).get("reason") == "client_override"
    _record("routing never engages with an explicit model", ok, json.dumps(layer.get("details")))


async def test_prefix_alignment(client: httpx.AsyncClient, taut_url: str) -> None:
    print("\n=== prefix_alignment ===")
    anthropic_body = await _call(client, taut_url, model=ANTHROPIC_MODEL, namespace=_ns("prefix-a"), context=CONTEXT_A)
    ollama_body = await _call(client, taut_url, model=OLLAMA_MODEL, namespace=_ns("prefix-o"), context=CONTEXT_A)

    a_layer = _layer(anthropic_body, "prefix_alignment")
    o_layer = _layer(ollama_body, "prefix_alignment")

    _record("applied for anthropic-routed calls", a_layer.get("applied") is True, json.dumps(a_layer.get("details")))
    _record("anthropic route gets cache_control-eligible provider tag",
             a_layer.get("details", {}).get("provider") == "anthropic", json.dumps(a_layer.get("details")))
    _record("applied for ollama-routed calls too (generic alignment)",
             o_layer.get("applied") is True, json.dumps(o_layer.get("details")))


async def test_compression(client: httpx.AsyncClient, taut_url: str) -> None:
    print("\n=== compression (expected NOT applied — our payloads are prose, not JSON tables) ===")
    body = await _call(client, taut_url, model=ANTHROPIC_MODEL, namespace=_ns("compression"), context=CONTEXT_A)
    layer = _layer(body, "compression")
    _record("compression does not fire on prose payloads", layer.get("applied") is False,
             f"applied={layer.get('applied')}")


async def test_context_guard(client: httpx.AsyncClient, taut_url: str) -> None:
    print("\n=== context_guard ===")

    normal = await _call(client, taut_url, model=OLLAMA_MODEL, namespace=_ns("guard-normal"), context=CONTEXT_A)
    normal_layer = _layer(normal, "context_guard")
    _record("normal-size request passes", normal_layer.get("applied") is False,
            json.dumps(normal_layer.get("details")))

    huge = "The quick brown fox jumps over the lazy dog. " * 8000  # ~80k tokens, well over qwen2.5:7b's 32768 limit
    resp = await client.post(
        f"{taut_url}/v1/chat/completions",
        json={"model": OLLAMA_MODEL, "messages": [
            {"role": "system", "content": SYSTEM},
            {"role": "user", "content": huge},
        ]},
        headers={"X-Taut-Namespace": _ns("guard-oversized")},
        timeout=60.0,
    )
    body = resp.json()
    ok = resp.status_code == 400 and body.get("error", {}).get("code") == "context_length_exceeded"
    _record("oversized request is rejected with context_length_exceeded", ok,
            f"status={resp.status_code} error={body.get('error', {}).get('message')}")


async def _run(taut_url: str) -> None:
    async with httpx.AsyncClient() as client:
        await test_semantic_cache(client, taut_url)
        await test_tiered_routing(client, taut_url)
        await test_prefix_alignment(client, taut_url)
        await test_compression(client, taut_url)
        await test_context_guard(client, taut_url)

        metrics = (await client.get(f"{taut_url}/v1/taut/metrics")).json()

    print("\n=== Summary ===")
    failures = [r for r in _results if r[1] == FAIL]
    print(f"{len(_results) - len(failures)}/{len(_results)} checks passed")
    if failures:
        for scenario, _, detail in failures:
            print(f"  FAILED: {scenario} ({detail})")

    print("\n=== taut/metrics snapshot ===")
    print(json.dumps(metrics, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--taut-url", default="http://localhost:8000", help="taut base URL")
    args = parser.parse_args()

    asyncio.run(_run(args.taut_url))


if __name__ == "__main__":
    main()
