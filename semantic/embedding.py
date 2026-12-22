import asyncio
import os
import threading
import unicodedata

from .config import DIMENSION, ModelSettings


def preprocess(text: str) -> str:
    normalized = unicodedata.normalize("NFC", text)
    return " ".join(normalized.replace("\x00", " ").split())


class Embedder:
    def __init__(self, settings: ModelSettings):
        self.settings = settings
        self._model = None
        self._lock = threading.Lock()

    def _load(self, *, local_only=False):
        os.environ.setdefault("HF_HOME", str(self.settings.cache.parent))
        os.environ.setdefault("HF_HUB_DISABLE_XET", "1")
        os.environ.setdefault("HF_HUB_DISABLE_TELEMETRY", "1")
        os.environ.setdefault("TOKENIZERS_PARALLELISM", "false")
        import torch
        from sentence_transformers import SentenceTransformer

        torch.set_num_threads(self.settings.threads)
        model = SentenceTransformer(
            self.settings.name, revision=self.settings.revision, device="cpu",
            cache_folder=str(self.settings.cache), trust_remote_code=False,
            local_files_only=local_only,
            model_kwargs={"use_safetensors": True},
        )
        if model.get_sentence_embedding_dimension() != DIMENSION:
            raise ValueError(f"The configured model must emit {DIMENSION} dimensions")
        if self.settings.max_tokens > model.max_seq_length:
            raise ValueError("EMBEDDING_MAX_TOKENS exceeds the model sequence limit")
        model.max_seq_length = self.settings.max_tokens
        return model

    def _encode(self, texts: list[str], *, local_only=False):
        with self._lock:
            if self._model is None:
                self._model = self._load(local_only=True) if local_only else self._load()
            vectors = self._model.encode(
                texts, batch_size=self.settings.batch_size, normalize_embeddings=True,
                show_progress_bar=False, convert_to_numpy=True,
            )
            if vectors.shape != (len(texts), DIMENSION):
                raise ValueError(f"Unexpected embedding shape {vectors.shape}")
            return vectors

    async def encode(self, texts: list[str], *, local_only=False):
        if not texts:
            return []
        return await asyncio.to_thread(self._encode, texts, local_only=local_only)
