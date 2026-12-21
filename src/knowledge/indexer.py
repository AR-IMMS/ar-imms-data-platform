"""Qdrant hybrid indexer for versioned Runbooks and engineer-verified IncidentCases."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from pathlib import Path

from qdrant_client import QdrantClient, models

from contracts.v1 import IncidentCaseV1 as IncidentCase
from contracts.v1 import RunbookChunkV1
from knowledge.chunker import parse_runbook_markdown
from knowledge.embedder import HybridEmbedder, LocalHybridEmbedder

_POINT_NS = uuid.UUID("7a4e6b21-1f3e-4c9a-9b7a-61e4b8c3f101")


@dataclass(frozen=True)
class IndexStats:
    """Summary returned after indexing documents into a Qdrant collection."""

    collection: str
    upserted: int


def _deterministic_point_id(key: str) -> str:
    return str(uuid.uuid5(_POINT_NS, key))


class KnowledgeIndexer:
    """Indexes RunbookChunkV1 and verified IncidentCaseV1 records into Qdrant."""

    def __init__(
        self,
        qdrant_url: str = "http://127.0.0.1:6333",
        *,
        client: QdrantClient | None = None,
        embedder: HybridEmbedder | None = None,
    ) -> None:
        self.qdrant_url = qdrant_url
        self._client = client
        self.embedder: HybridEmbedder = embedder or LocalHybridEmbedder()

    @property
    def client(self) -> QdrantClient:
        if self._client is None:
            self._client = QdrantClient(url=self.qdrant_url, timeout=15.0)
        return self._client

    def ensure_collection(self, collection: str) -> None:
        """Create a hybrid dense+sparse collection if it does not already exist."""
        if self.client.collection_exists(collection):
            return
        self.client.create_collection(
            collection_name=collection,
            vectors_config={
                "dense": models.VectorParams(
                    size=self.embedder.dim,
                    distance=models.Distance.COSINE,
                )
            },
            sparse_vectors_config={
                "sparse": models.SparseVectorParams(modifier=models.Modifier.IDF)
            },
        )

    def index_runbook_chunks(
        self,
        chunks: list[RunbookChunkV1],
        collection: str = "runbooks",
    ) -> IndexStats:
        """Upsert pre-parsed ``RunbookChunkV1`` chunks idempotently into Qdrant."""
        self.ensure_collection(collection)
        points: list[models.PointStruct] = []
        for chunk in chunks:
            embed_text = f"{chunk.title} {chunk.section}\n{chunk.text}"
            dense, sp_idx, sp_val = self.embedder.embed(embed_text)
            payload = chunk.model_dump(by_alias=True)
            points.append(
                models.PointStruct(
                    id=_deterministic_point_id(chunk.chunk_id),
                    vector={
                        "dense": dense,
                        "sparse": models.SparseVector(indices=sp_idx, values=sp_val),
                    },
                    payload=payload,
                )
            )
        if points:
            self.client.upsert(collection_name=collection, points=points, wait=True)
        return IndexStats(collection=collection, upserted=len(points))

    def index_runbooks_dir(
        self,
        runbooks_dir: Path,
        collection: str = "runbooks",
    ) -> IndexStats:
        """Parse and index every ``*.md`` runbook file inside ``runbooks_dir``."""
        chunks: list[RunbookChunkV1] = []
        for md_path in sorted(runbooks_dir.glob("*.md")):
            chunks.extend(parse_runbook_markdown(md_path))
        return self.index_runbook_chunks(chunks, collection=collection)

    def index_incident_case(
        self,
        case: IncidentCase,
        collection: str = "incident_cases",
    ) -> IndexStats:
        """Index an engineer-verified incident case into Qdrant.

        Raises:
            ValueError: If ``case.verified_by_engineer`` is not ``True``.
        """
        if not case.verified_by_engineer:
            raise ValueError(
                "Refusing to index unverified incident case into trusted knowledge store"
            )
        self.ensure_collection(collection)
        steps_text = "\n".join(f"- {s}" for s in case.effective_steps)
        embed_text = (
            f"{case.asset_type} {case.service or ''} {case.symptoms_summary}\n"
            f"Root cause: {case.confirmed_root_cause}\n{steps_text}"
        )
        dense, sp_idx, sp_val = self.embedder.embed(embed_text)
        payload = {
            **case.model_dump(by_alias=True),
            "doc_id": f"case:{case.incident_id}",
            "chunk_id": f"case:{case.incident_id}",
            "title": f"Verified Incident {case.incident_id}: {case.confirmed_root_cause}",
            "section": "Verified Remediation",
            "asset_types": [case.asset_type.upper()],
            "services": [case.service] if case.service else [],
            "text": f"Symptoms: {case.symptoms_summary}\nRoot cause: {case.confirmed_root_cause}\n{steps_text}",
            "source_uri": f"case://{case.incident_id}",
        }
        point = models.PointStruct(
            id=_deterministic_point_id(f"case:{case.incident_id}"),
            vector={
                "dense": dense,
                "sparse": models.SparseVector(indices=sp_idx, values=sp_val),
            },
            payload=payload,
        )
        self.client.upsert(collection_name=collection, points=[point], wait=True)
        return IndexStats(collection=collection, upserted=1)

    def create_collection_snapshot(self, collection: str) -> str:
        """Create an immutable Qdrant snapshot and return its identifier."""
        snap = self.client.create_snapshot(collection_name=collection, wait=True)
        return str(snap.name) if snap is not None else ""
