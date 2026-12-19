from __future__ import annotations

from typing import Any


def log_eval_run(
    experiment_name: str,
    params: dict[str, Any],
    metrics: dict[str, float],
) -> None:
    """Strictly offline MLflow experiment tracking hook (never imported by ai_runtime)."""
    import mlflow

    mlflow.set_experiment(experiment_name)
    with mlflow.start_run():
        mlflow.log_params(params)
        mlflow.log_metrics(metrics)
