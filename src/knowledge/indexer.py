"""Qdrant hybrid indexer with clean doc_id/source_hash sync and payload indexes."""

from __future__ import annotations

import logging
import uuid
from pathlib import Path

from qdrant_client import QdrantClient, models

from contracts.v1 import IncidentCaseV1 as IncidentCase
from contracts.v1 import RunbookChunkV1, SyncStatsV1
from knowledge.chunker import parse_runbook_markdown
from knowledge.embedder import HybridEmbedder, LocalHybridEmbedder

logger = logging.getLogger(__name__)
_POINT_NS = uuid.UUID("7a4e6b21-1f3e-4c9a-9b7a-61e4b8c3f101")


def _deterministic_point_id(key: str) -> str:
    return str(uuid.uuid5(_POINT_NS, key))


class IndexStats:
    """Summary returned after indexing documents into a Qdrant collection."""

    def __init__(self, collection: str, upserted: int) -> None:
        self.collection = collection
        self.upserted = upserted

    def __repr__(self) -> str:
        return f"IndexStats(collection={self.collection!r}, upserted={self.upserted!r})"

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, IndexStats)
            and self.collection == other.collection
            and self.upserted == other.upserted
        )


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
        """Create a hybrid dense+sparse collection and payload indexes if missing."""
        if not self.client.collection_exists(collection):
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
            for field_name in ("doc_id", "asset_types", "services", "domain", "env"):
                try:
                    self.client.create_payload_index(
                        collection_name=collection,
                        field_name=field_name,
                        field_schema=models.PayloadSchemaType.KEYWORD,
                    )
                except Exception:
                    # In-memory Qdrant ignores or warns on certain payload index ops.
                    pass

    def _list_doc_hashes(self, collection: str) -> dict[str, tuple[set[str], int]]:
        """Return ``doc_id -> (set of source_hashes, point_count)`` across collection."""
        if not self.client.collection_exists(collection):
            return {}
        docs: dict[str, tuple[set[str], int]] = {}
        offset = None
        while True:
            points, next_offset = self.client.scroll(
                collection_name=collection,
                limit=256,
                offset=offset,
                with_payload=["doc_id", "source_hash"],
                with_vectors=False,
            )
            for pt in points:
                payload = pt.payload or {}
                doc_id = str(payload.get("doc_id") or "").strip()
                if not doc_id:
                    continue
                sh = str(payload.get("source_hash") or "")
                hashes, count = docs.get(doc_id, (set(), 0))
                hashes.add(sh)
                docs[doc_id] = (hashes, count + 1)
            if next_offset is None or not points:
                break
            offset = next_offset
        return docs

    def delete_doc(self, doc_id: str, collection: str = "runbooks") -> int:
        """Delete all points belonging to ``doc_id`` and return count removed."""
        if not self.client.collection_exists(collection):
            return 0
        flt = models.Filter(
            must=[models.FieldCondition(key="doc_id", match=models.MatchValue(value=doc_id))]
        )
        count_res = self.client.count(collection_name=collection, count_filter=flt, exact=True)
        existing_count = int(getattr(count_res, "count", 0))
        if existing_count > 0:
            self.client.delete(
                collection_name=collection,
                points_selector=models.FilterSelector(filter=flt),
                wait=True,
            )
        return existing_count

    def index_runbook_chunks(
        self,
        chunks: list[RunbookChunkV1],
        collection: str = "runbooks",
    ) -> IndexStats:
        """Upsert pre-parsed ``RunbookChunkV1`` chunks idempotently into Qdrant."""
        self.ensure_collection(collection)
        if not chunks:
            return IndexStats(collection=collection, upserted=0)
        texts = [f"{chunk.title} {chunk.section}\n{chunk.text}" for chunk in chunks]
        vectors = self.embedder.embed_batch(texts)
        points: list[models.PointStruct] = []
        for chunk, (dense, sp_idx, sp_val) in zip(chunks, vectors, strict=True):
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

    def sync_runbooks_dir(
        self,
        runbooks_dir: Path,
        collection: str = "runbooks",
    ) -> SyncStatsV1:
        """Incrementally sync ``runbooks_dir`` removing stale chunks and orphaned docs."""
        self.ensure_collection(collection)
        existing = self._list_doc_hashes(collection)
        seen_doc_ids: set[str] = set()
        docs_scanned = 0
        docs_updated = 0
        docs_skipped = 0
        stale_deleted = 0
        upserted = 0

        for md_path in sorted(runbooks_dir.glob("*.md")):
            chunks = parse_runbook_markdown(md_path)
            if not chunks:
                continue
            docs_scanned += 1
            doc_id = chunks[0].doc_id
            source_hash = chunks[0].source_hash
            seen_doc_ids.add(doc_id)

            prev = existing.get(doc_id)
            if prev is not None and prev[0] == {source_hash} and prev[1] == len(chunks):
                docs_skipped += 1
                continue

            if prev is not None:
                stale_deleted += self.delete_doc(doc_id, collection=collection)
            stats = self.index_runbook_chunks(chunks, collection=collection)
            docs_updated += 1
            upserted += stats.upserted

        for orphan_doc_id in sorted(set(existing.keys()) - seen_doc_ids):
            stale_deleted += self.delete_doc(orphan_doc_id, collection=collection)

        return SyncStatsV1(
            collection=collection,
            docs_scanned=docs_scanned,
            docs_updated=docs_updated,
            docs_skipped_unchanged=docs_skipped,
            stale_points_deleted=stale_deleted,
            upserted_points=upserted,
        )

    def index_incident_case(
        self,
        case: IncidentCase,
        collection: str = "incident_cases",
    ) -> IndexStats:
        """Index an engineer-verified incident case into Qdrant replacing stale points."""
        if not case.verified_by_engineer:
            raise ValueError(
                "Refusing to index unverified incident case into trusted knowledge store"
            )
        self.ensure_collection(collection)
        doc_id = f"case:{case.incident_id}"
        self.delete_doc(doc_id, collection=collection)

        steps_text = "\n".join(f"- {s}" for s in case.effective_steps)
        embed_text = (
            f"{case.domain} {case.asset_type} {case.service or ''} {case.symptoms_summary}\n"
            f"Root cause: {case.confirmed_root_cause}\n{steps_text}"
        )
        dense, sp_idx, sp_val = self.embedder.embed(embed_text)
        normalized_asset = case.asset_type.strip().upper()
        asset_types = (
            ["NODE", "SERVER"]
            if normalized_asset in {"NODE", "SERVER"}
            else [normalized_asset]
        )
        payload = {
            **case.model_dump(by_alias=True),
            "doc_id": doc_id,
            "chunk_id": doc_id,
            "title": f"Verified Incident {case.incident_id}: {case.confirmed_root_cause}",
            "section": "Verified Remediation",
            "domain": case.domain,
            "asset_types": asset_types,
            "services": [case.service] if case.service else [],
            "text": f"Symptoms: {case.symptoms_summary}\nRoot cause: {case.confirmed_root_cause}\n{steps_text}",
            "source_uri": f"case://{case.incident_id}",
        }
        point = models.PointStruct(
            id=_deterministic_point_id(doc_id),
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
