"""Strictly offline MLflow experiment tracking hook (never imported by ai_runtime)."""

from __future__ import annotations

from pathlib import Path
from typing import Any


def _normalize_tracking_uri(tracking_uri: str | None) -> str:
    """Normalize local tracking URIs to MLflow 3.x SQLite backend when needed."""
    if not tracking_uri:
        return "sqlite:///mlflow.db"
    if tracking_uri.startswith("sqlite:///"):
        return tracking_uri
    if tracking_uri.startswith("file:///"):
        raw_path = tracking_uri[len("file:///") :]
        db_path = Path(raw_path) / "mlflow.db"
        db_path.parent.mkdir(parents=True, exist_ok=True)
        return f"sqlite:///{db_path.as_posix()}"
    return tracking_uri


def log_eval_run(
    experiment_name: str,
    params: dict[str, Any],
    metrics: dict[str, float | None],
    *,
    tracking_uri: str | None = None,
    artifact_path: Path | None = None,
    run_name: str | None = None,
) -> str:
    """Log an offline evaluation run to MLflow and return the created ``run_id``."""
    import mlflow

    mlflow.set_tracking_uri(_normalize_tracking_uri(tracking_uri))
    mlflow.set_experiment(experiment_name)
    with mlflow.start_run(run_name=run_name) as run:
        mlflow.log_params({k: str(v) for k, v in params.items()})
        mlflow.log_metrics({k: float(v) for k, v in metrics.items() if v is not None})
        if artifact_path is not None and artifact_path.exists():
            mlflow.log_artifact(str(artifact_path))
        return str(run.info.run_id)
