"""Single LLM gateway. Every LLM call in the codebase goes through complete()."""
import json, asyncio, logging
import httpx, openai
from pydantic import BaseModel
from newsagg import config

logger = logging.getLogger(__name__)

# max_retries=0 on both clients: retries and fallback are this module's job
# alone (ADR-3 — "one choke point for retries, fallback, metrics"). Without
# this, the openai SDK's own default (2 retries -> 3 HTTP calls per
# .create()) would silently triple the latency/cost of every attempt in the
# loop below before our own retry-then-fallback logic ever gets a turn.
_taut = openai.AsyncOpenAI(base_url=config.TAUT_URL, api_key="taut-local", max_retries=0)
_anthropic = openai.AsyncOpenAI(
    base_url="https://api.anthropic.com/v1/",
    api_key=config.ANTHROPIC_API_KEY,
    max_retries=0,
) if config.ANTHROPIC_API_KEY else None

# taut/litellm-style provider prefixes for the routed call; bare model ids
# below are for the direct-Anthropic fallback client, which needs no prefix.
TIER_MODELS = {"simple": f"ollama/{config.OLLAMA_MODEL}", "standard": "anthropic/claude-haiku-4-5-20251001",
               "complex": "anthropic/claude-sonnet-5"}
_FALLBACK_MODELS = {"simple": "claude-haiku-4-5-20251001", "standard": "claude-haiku-4-5-20251001",
                     "complex": "claude-sonnet-5"}


async def complete(*, tier: str, system: str, user: str, context: str | None = None,
                   response_model: type[BaseModel] | None = None,
                   namespace: str = "system", max_retries: int = 2):
    """Returns str or a parsed response_model instance.

    `context` (e.g. retrieved documents) is sent as its own message BEFORE
    `user`, never concatenated into it. Taut's semantic cache embeds only
    the last user-role message for its similarity key (see taut's
    docs/integration.md "Keep the query separate from the boilerplate") —
    stuffing context+query into one message lets a large constant prompt
    dominate that embedding, so two calls with completely different
    retrieved context can look identical to the cache and return a stale
    answer. Keeping `context` as an earlier message means it factors into
    the cache's scope hash instead, so different context correctly misses
    the cache rather than false-hitting.
    """
    messages = [{"role": "system", "content": system}]
    if context:
        messages.append({"role": "user", "content": context})
    messages.append({"role": "user", "content": user})
    headers = {"X-Taut-Namespace": namespace}
    if response_model is not None:
        messages[0]["content"] += ("\nRespond with JSON matching this schema exactly:\n"
                                   + json.dumps(response_model.model_json_schema()))
    last_err = None
    for attempt in range(max_retries):
        for client, model in ((_taut, TIER_MODELS[tier]), (_anthropic, _FALLBACK_MODELS[tier])):
            if client is None:
                continue
            kwargs = {}
            if response_model is not None:
                # Anthropic's OpenAI-compat endpoint 400s on {"type": "json_object"}
                # ("Input should be 'json_schema'") — the direct-Anthropic fallback
                # needs the stricter json_schema shape. taut/litellm tolerate either,
                # so use json_schema for both rather than branching per client.
                kwargs["response_format"] = {
                    "type": "json_schema",
                    "json_schema": {
                        "name": response_model.__name__,
                        "schema": response_model.model_json_schema(),
                    },
                }
            try:
                resp = await client.chat.completions.create(
                    model=model, messages=messages,
                    extra_headers=headers if client is _taut else {}, **kwargs)
                text = _strip_code_fence(resp.choices[0].message.content)
                return response_model.model_validate_json(text) if response_model else text
            except Exception as e:           # noqa: BLE001 — gateway boundary
                last_err = e
                logger.warning("LLM call failed (%s, attempt %d): %s", model, attempt, e)
        await asyncio.sleep(2 ** attempt)
    raise RuntimeError(f"All LLM routes failed after {max_retries} attempts") from last_err


def _strip_code_fence(text: str) -> str:
    """Some models wrap JSON responses in a ```json ... ``` fence despite
    response_format instructions. Defense-in-depth: strip it if present so
    response_model parsing doesn't choke on it."""
    stripped = text.strip()
    if stripped.startswith("```"):
        stripped = stripped.split("\n", 1)[1] if "\n" in stripped else stripped[3:]
        if stripped.rstrip().endswith("```"):
            stripped = stripped.rstrip()[:-3]
    return stripped.strip()
