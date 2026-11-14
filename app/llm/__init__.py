from ..config import Settings
from .client import LLMClient
from .fake import FakeProvider
from .providers import GeminiProvider, OllamaProvider


def build_llm(pool, s: Settings) -> LLMClient:
    if s.llm_provider == "gemini":
        provider = GeminiProvider(s.gemini_api_key, s.llm_model)
    elif s.llm_provider == "ollama":
        provider = OllamaProvider(s.ollama_host, s.llm_model)
    else:
        provider = FakeProvider()
    return LLMClient(pool, provider, rpm=s.llm_rpm if s.llm_provider != "fake" else 0)
