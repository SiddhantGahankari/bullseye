"""Lightweight FastAPI service for serving online features from Bigtable."""

import logging
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from features.registry.records import (
    FEATURE_GROUP_MARKET_MICROSTRUCTURE,
    FEATURE_VERSION,
)
from storage.bigtable_store import OnlineFeatureStore
from storage.settings import load_bigtable_settings

logger = logging.getLogger(__name__)


def create_app(
    store: OnlineFeatureStore | None = None,
    clock: Callable[[], datetime] | None = None,
) -> Any:
    """Create and configure the FastAPI application.

    Args:
        store: OnlineFeatureStore instance. If None, created lazily from the
            environment.
        clock: Optional clock callable for deterministic testing.
    """
    from fastapi import FastAPI, HTTPException, Path, Query, status
    from fastapi.responses import JSONResponse

    from serving.models import (
        BatchFeatureRequest,
        BatchFeatureResponse,
        FeatureRecordResponse,
        HealthResponse,
        ReadinessResponse,
    )

    app = FastAPI(
        title="Bullseye Feature Serving API",
        version="0.1.0",
        description="Low-latency feature serving API backed by Google Cloud Bigtable",
    )

    _clock = clock or (lambda: datetime.now(UTC))

    def get_store() -> OnlineFeatureStore:
        nonlocal store
        if store is None:
            try:
                settings = load_bigtable_settings()
            except ValueError as val_err:
                logger.error(
                    "Configuration error loading Bigtable settings: %s", val_err
                )
                raise RuntimeError(
                    f"Bigtable configuration missing: {val_err}"
                ) from val_err
            except Exception as err:
                logger.error("Failed to load Bigtable settings: %s", err)
                raise RuntimeError(
                    f"Failed to load Bigtable configuration: {err}"
                ) from err

            from storage.bigtable_store import create_online_store

            try:
                store = create_online_store(settings)
            except Exception as err:
                logger.error("Failed to initialize Bigtable store client: %s", err)
                raise RuntimeError(
                    f"Bigtable client initialization error: {err}"
                ) from err
        return store

    @app.get("/health", tags=["Observability"])
    def health_check() -> dict[str, Any]:
        """Liveness check returning service health."""
        return HealthResponse().to_dict()

    @app.get("/ready", tags=["Observability"])
    def readiness_check() -> Any:
        """Readiness check validating Bigtable configuration and connectivity."""
        try:
            s = get_store()
            # Perform a test probe to check table accessibility
            # Read a probe key to test client, credentials, instance and table
            probe_symbol = "PROBE"
            s.read_latest(probe_symbol)

            return ReadinessResponse(
                status="ready",
                bigtable_connected=True,
                details="OnlineFeatureStore is connected and ready",
            ).to_dict()
        except Exception as err:
            logger.error("Readiness probe failed: %s", err, exc_info=True)
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={
                    "status": "not_ready",
                    "bigtable_connected": False,
                    "details": f"Bigtable unavailable: {err}",
                },
            )

    @app.get(
        "/features/{symbol}",
        tags=["Features"],
    )
    def get_features(
        symbol: str = Path(
            ...,
            min_length=1,
            max_length=10,
            pattern="^[A-Za-z0-9.]+$",
            description="Stock ticker symbol (e.g. AAPL, MSFT)",
        ),
        feature_group: str = Query(
            default=FEATURE_GROUP_MARKET_MICROSTRUCTURE,
            description="Feature group identifier",
        ),
        feature_version: int = Query(
            default=FEATURE_VERSION,
            ge=1,
            description="Feature version",
        ),
        max_staleness: float | None = Query(
            default=None,
            gt=0,
            description="Maximum allowed staleness in seconds",
        ),
    ) -> dict[str, Any]:
        """Return the latest online feature values for a single symbol."""
        clean_symbol = symbol.strip().upper()

        try:
            s = get_store()
        except RuntimeError as cfg_err:
            logger.error(
                "Database connection unavailable for request %s: %s",
                clean_symbol,
                cfg_err,
            )
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=str(cfg_err),
            ) from cfg_err

        try:
            record = s.read_latest(
                clean_symbol,
                feature_group=feature_group,
                feature_version=feature_version,
            )
        except ValueError as val_err:
            logger.warning(
                "Invalid request parameters for %s: %s", clean_symbol, val_err
            )
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(val_err),
            ) from val_err
        except Exception as err:
            logger.error(
                "Failed to read features from Bigtable for %s: %s",
                clean_symbol,
                err,
                exc_info=True,
            )
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=f"Bigtable service error while reading {clean_symbol}: {err}",
            ) from err

        if record is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"No features found for symbol {clean_symbol!r}",
            )

        now = _clock()
        response = FeatureRecordResponse.from_feature_record(
            record,
            now=now,
            max_staleness_seconds=max_staleness,
        )

        return response.to_dict()

    @app.post(
        "/features/batch",
        tags=["Features"],
    )
    def get_features_batch(
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Batch lookup of latest features for multiple symbols."""
        try:
            request = BatchFeatureRequest(
                symbols=payload.get("symbols", []),
                feature_group=payload.get(
                    "feature_group", FEATURE_GROUP_MARKET_MICROSTRUCTURE
                ),
                feature_version=payload.get("feature_version", FEATURE_VERSION),
                max_staleness_seconds=payload.get("max_staleness_seconds"),
            )
        except ValueError as err:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=str(err),
            ) from err

        try:
            s = get_store()
        except RuntimeError as cfg_err:
            logger.error(
                "Database connection unavailable for batch request: %s", cfg_err
            )
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=str(cfg_err),
            ) from cfg_err

        now = _clock()
        results: dict[str, FeatureRecordResponse | None] = {}
        found_count = 0
        missing_count = 0

        unique_symbols = list(
            dict.fromkeys(sym.strip().upper() for sym in request.symbols if sym.strip())
        )

        # One Bigtable request for the whole watchlist. If it fails (for example one
        # unreadable row), fall back to per-symbol reads so one bad row only blanks
        # its own symbol.
        try:
            records = s.read_latest_many(
                unique_symbols,
                feature_group=request.feature_group,
                feature_version=request.feature_version,
            )
        except Exception as err:
            logger.warning("Batch read failed, reading symbols one by one: %s", err)
            records = None

        for symbol in unique_symbols:
            try:
                if records is not None:
                    record = records.get(symbol)
                else:
                    record = s.read_latest(
                        symbol,
                        feature_group=request.feature_group,
                        feature_version=request.feature_version,
                    )
                if record is not None:
                    results[symbol] = FeatureRecordResponse.from_feature_record(
                        record,
                        now=now,
                        max_staleness_seconds=request.max_staleness_seconds,
                    )
                    found_count += 1
                else:
                    results[symbol] = None
                    missing_count += 1
            except Exception as err:
                logger.error("Batch lookup error for %s: %s", symbol, err)
                results[symbol] = None
                missing_count += 1

        response = BatchFeatureResponse(
            results=results,
            found_count=found_count,
            missing_count=missing_count,
        )
        return response.to_dict()

    return app
