from __future__ import annotations

import hashlib
import json
import math
import re
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

import httpx

from app.core.config import Settings

NOMIC_DOCUMENT_PREFIX = "search_document: "
NOMIC_QUERY_PREFIX = "search_query: "
DIMENSION_PROBE = "Astra knowledge indexing dimension probe."
_DIGEST_PATTERN = re.compile(r"^[0-9a-fA-F]{64}$")


class EmbeddingError(Exception):
    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(message)


@dataclass(frozen=True)
class ModelDigest:
    model_name: str
    digest: str


@dataclass(frozen=True)
class EmbeddingConfiguration:
    configuration_id: str
    collection_name: str
    configuration_json: str
    model_name: str
    model_digest: str
    vector_dimension: int
    prefix_strategy: str
    document_prefix: str
    query_prefix: str


ClientFactory = Callable[..., httpx.AsyncClient]


def prefix_strategy_for_model(model_name: str) -> tuple[str, str, str]:
    normalized = model_name.strip().lower()
    if normalized == "nomic-embed-text" or normalized.startswith("nomic-embed-text:"):
        return "nomic_task_prefixes_v1", NOMIC_DOCUMENT_PREFIX, NOMIC_QUERY_PREFIX
    return "none_v1", "", ""


def _canonical_model_name(model_name: str) -> str:
    return model_name.strip().lower()


def _collection_name(model_name: str, dimension: int, config_id: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "_", _canonical_model_name(model_name)).strip("_")
    slug = slug[:48].strip("_") or "embedding_model"
    return f"astra_knowledge_{slug}_{dimension}_{config_id[:8]}"


def create_embedding_configuration(
    model_name: str,
    model_digest: str,
    vector_dimension: int,
    *,
    prefix_strategy: str | None = None,
) -> EmbeddingConfiguration:
    if vector_dimension <= 0:
        raise ValueError("Vector dimension must be positive")
    normalized_model = _canonical_model_name(model_name)
    if prefix_strategy is None:
        prefix_strategy, document_prefix, query_prefix = prefix_strategy_for_model(model_name)
    elif prefix_strategy == "nomic_task_prefixes_v1":
        if normalized_model != "nomic-embed-text" and not normalized_model.startswith(
            "nomic-embed-text:"
        ):
            raise ValueError("Nomic prefix strategy is only valid for nomic-embed-text")
        document_prefix, query_prefix = NOMIC_DOCUMENT_PREFIX, NOMIC_QUERY_PREFIX
    elif prefix_strategy == "none_v1":
        document_prefix, query_prefix = "", ""
    else:
        raise ValueError("Unsupported embedding prefix strategy")
    normalized_digest = model_digest.strip().lower()
    identity = {
        "distance": "cosine",
        "document_prefix": document_prefix,
        "model_digest": normalized_digest,
        "model_name": normalized_model,
        "normalize_embeddings": False,
        "query_prefix": query_prefix,
        "truncate": False,
        "vector_dimension": vector_dimension,
        "prefix_strategy": prefix_strategy,
    }
    canonical = json.dumps(identity, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    config_id = hashlib.sha256(canonical.encode("ascii")).hexdigest()
    return EmbeddingConfiguration(
        configuration_id=config_id,
        collection_name=_collection_name(normalized_model, vector_dimension, config_id),
        configuration_json=canonical,
        model_name=normalized_model,
        model_digest=normalized_digest,
        vector_dimension=vector_dimension,
        prefix_strategy=prefix_strategy,
        document_prefix=document_prefix,
        query_prefix=query_prefix,
    )


class OllamaEmbeddingClient:
    def __init__(
        self,
        settings: Settings,
        *,
        client_factory: ClientFactory = httpx.AsyncClient,
        cache_seconds: float | None = None,
    ) -> None:
        self.settings = settings
        self.client_factory = client_factory
        self.cache_seconds = cache_seconds or settings.indexing_status_cache_seconds
        self._model_cache: dict[str, tuple[float, ModelDigest]] = {}

    async def get_model_digest(
        self,
        *,
        force_refresh: bool = False,
        model_name: str | None = None,
    ) -> ModelDigest:
        now = time.monotonic()
        configured = (model_name or self.settings.ollama_embedding_model).strip()
        normalized = _canonical_model_name(configured)
        cached = self._model_cache.get(normalized)
        if not force_refresh and cached and now - cached[0] < self.cache_seconds:
            return cached[1]

        payload = await self._request_json("GET", "/api/tags")
        models = payload.get("models")
        if not isinstance(models, list):
            raise EmbeddingError(
                "embedding_request_failed", "Ollama returned an invalid model list."
            )

        matches: list[dict[str, Any]] = []
        for model in models:
            if not isinstance(model, dict):
                continue
            names = {
                _canonical_model_name(value)
                for value in (model.get("name"), model.get("model"))
                if isinstance(value, str)
            }
            if normalized in names or (":" not in normalized and f"{normalized}:latest" in names):
                matches.append(model)
        if not matches:
            raise EmbeddingError(
                "embedding_model_missing",
                f"Embedding model '{configured}' is not installed. "
                f"Run `ollama pull {configured}` manually.",
            )

        digest = matches[0].get("digest")
        if not isinstance(digest, str) or not _DIGEST_PATTERN.fullmatch(digest):
            raise EmbeddingError(
                "embedding_request_failed", "Ollama returned an invalid model digest."
            )
        result = ModelDigest(configured.strip(), digest.lower())
        self._model_cache[normalized] = (now, result)
        return result

    async def embed(
        self,
        inputs: Sequence[str],
        *,
        document_prefix: str,
        expected_dimension: int | None = None,
        model_name: str | None = None,
    ) -> list[list[float]]:
        if not inputs or any(not isinstance(value, str) or not value for value in inputs):
            raise EmbeddingError(
                "invalid_embedding_response", "Embedding input must contain non-empty text."
            )
        requested_model = (model_name or self.settings.ollama_embedding_model).strip()
        payload = await self._request_json(
            "POST",
            "/api/embed",
            json={
                "model": requested_model,
                "input": [f"{document_prefix}{value}" for value in inputs],
                "truncate": False,
            },
            model_name=requested_model,
        )
        vectors = payload.get("embeddings")
        if not isinstance(vectors, list) or len(vectors) != len(inputs):
            raise EmbeddingError(
                "invalid_embedding_response",
                "Ollama returned a different number of vectors than requested.",
            )

        validated: list[list[float]] = []
        discovered_dimension: int | None = expected_dimension
        for vector in vectors:
            if not isinstance(vector, list) or not vector:
                raise EmbeddingError(
                    "invalid_embedding_response", "Ollama returned an empty or malformed vector."
                )
            if discovered_dimension is None:
                discovered_dimension = len(vector)
            if len(vector) != discovered_dimension:
                raise EmbeddingError(
                    "dimension_mismatch", "Ollama returned vectors with inconsistent dimensions."
                )
            values: list[float] = []
            for value in vector:
                if isinstance(value, bool) or not isinstance(value, int | float):
                    raise EmbeddingError(
                        "invalid_embedding_response", "Ollama returned a non-numeric vector."
                    )
                numeric = float(value)
                if not math.isfinite(numeric):
                    raise EmbeddingError(
                        "invalid_embedding_response", "Ollama returned a non-finite vector."
                    )
                values.append(numeric)
            validated.append(values)

        return validated

    async def _request_json(
        self,
        method: str,
        path: str,
        *,
        json: dict[str, Any] | None = None,
        model_name: str | None = None,
    ) -> dict[str, Any]:
        try:
            async with self.client_factory(
                base_url=self.settings.effective_ollama_url,
                timeout=httpx.Timeout(self.settings.embedding_timeout_seconds),
                trust_env=False,
            ) as client:
                response = await client.request(method, path, json=json)
        except httpx.TimeoutException:
            raise EmbeddingError(
                "ollama_timeout", "Ollama did not respond before the timeout."
            ) from None
        except httpx.HTTPError:
            raise EmbeddingError("ollama_unavailable", "Ollama is unavailable.") from None

        if response.status_code == 404 and model_name:
            raise EmbeddingError(
                "embedding_model_missing",
                f"Embedding model '{model_name}' is not installed. "
                f"Run `ollama pull {model_name}` manually.",
            )
        if not response.is_success:
            if response.status_code == 400 and path == "/api/embed":
                try:
                    error_text = str(response.json().get("error", "")).lower()
                except (ValueError, AttributeError):
                    error_text = ""
                if any(term in error_text for term in ("context", "too large", "token limit")):
                    raise EmbeddingError(
                        "embedding_input_too_large",
                        "An embedding input exceeds the model context window.",
                    )
            raise EmbeddingError(
                "embedding_request_failed", "Ollama rejected the embedding request."
            )
        try:
            body = response.json()
        except ValueError:
            raise EmbeddingError(
                "invalid_embedding_response", "Ollama returned invalid JSON."
            ) from None
        if not isinstance(body, dict):
            raise EmbeddingError(
                "invalid_embedding_response", "Ollama returned an invalid response."
            )
        return body
