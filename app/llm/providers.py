"""Provider adapters. Each one just turns (system, prompt) into text and maps HTTP failures onto our error classes."""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Protocol

import httpx

from ..errors import PermanentError, TransientError


@dataclass
class LLMResult:
    text: str
    input_tokens: int = 0
    output_tokens: int = 0


class Provider(Protocol):
    name: str
    model: str

    async def generate(self, system: str, prompt: str, schema_name: str, json_schema: dict) -> LLMResult: ...


def _raise_for(resp: httpx.Response) -> None:
    if resp.status_code == 429 or resp.status_code >= 500:
        raise TransientError(f"HTTP {resp.status_code}: {resp.text[:200]}")
    if resp.status_code >= 400:
        raise PermanentError(f"HTTP {resp.status_code}: {resp.text[:200]}")


class GeminiProvider:
    name = "gemini"

    def __init__(self, api_key: str, model: str = "gemini-flash-latest"):
        if not api_key:
            raise PermanentError("GEMINI_API_KEY is not set")
        self.api_key, self.model = api_key, model or "gemini-flash-latest"

    async def generate(self, system, prompt, schema_name, json_schema) -> LLMResult:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{self.model}:generateContent"
        body = {
            "systemInstruction": {"parts": [{"text": system}]},
            "contents": [{"role": "user", "parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json", "temperature": 0.1},
        }
        async with httpx.AsyncClient(timeout=90) as c:
            r = await c.post(url, json=body, headers={"x-goog-api-key": self.api_key})
        _raise_for(r)
        d = r.json()
        try:
            text = d["candidates"][0]["content"]["parts"][0]["text"]
        except (KeyError, IndexError):
            raise TransientError(f"empty Gemini response: {json.dumps(d)[:200]}")
        u = d.get("usageMetadata", {})
        return LLMResult(text, u.get("promptTokenCount", 0), u.get("candidatesTokenCount", 0))


class OllamaProvider:
    name = "ollama"

    def __init__(self, host: str, model: str):
        self.host, self.model = host.rstrip("/"), model or "llama3.1"

    async def generate(self, system, prompt, schema_name, json_schema) -> LLMResult:
        body = {"model": self.model, "stream": False, "format": json_schema,
                "messages": [{"role": "system", "content": system}, {"role": "user", "content": prompt}],
                "options": {"temperature": 0.1}}
        async with httpx.AsyncClient(timeout=300) as c:
            r = await c.post(f"{self.host}/api/chat", json=body)
        _raise_for(r)
        d = r.json()
        return LLMResult(d["message"]["content"], d.get("prompt_eval_count", 0), d.get("eval_count", 0))
