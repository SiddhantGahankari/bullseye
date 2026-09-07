"""Tests for the provider retry policy."""

import pytest

from ingestion.providers import (
    MalformedMessageError,
    MarketDataError,
    ProviderAuthenticationError,
    ProviderConnectionError,
    ProviderRateLimitError,
    ProviderSubscriptionError,
    RetryPolicy,
)


class TestRetryPolicy:
    """Tests for retry decisions and backoff delays."""

    @pytest.mark.parametrize(
        "exc_type", [ProviderConnectionError, ProviderRateLimitError]
    )
    def test_retries_transient_errors(self, exc_type: type[Exception]) -> None:
        assert RetryPolicy().should_retry(exc_type("down"), attempt=1)

    @pytest.mark.parametrize(
        "exc_type",
        [
            ProviderAuthenticationError,
            ProviderSubscriptionError,
            MalformedMessageError,
            MarketDataError,
            ValueError,
        ],
    )
    def test_does_not_retry_other_errors(self, exc_type: type[Exception]) -> None:
        assert not RetryPolicy().should_retry(exc_type("bad"), attempt=1)

    def test_stops_retrying_when_attempts_run_out(self) -> None:
        policy = RetryPolicy(max_attempts=3)
        exc = ProviderConnectionError("down")

        assert policy.should_retry(exc, attempt=2)
        assert not policy.should_retry(exc, attempt=3)

    def test_single_attempt_policy_never_retries(self) -> None:
        policy = RetryPolicy(max_attempts=1)

        assert not policy.should_retry(ProviderConnectionError("down"), attempt=1)

    def test_delay_doubles_until_capped(self) -> None:
        policy = RetryPolicy(base_delay_seconds=1.0, max_delay_seconds=5.0, jitter=0)

        delays = [policy.delay_for(attempt=attempt) for attempt in range(1, 6)]

        assert delays == [1.0, 2.0, 4.0, 5.0, 5.0]

    @pytest.mark.parametrize("jitter", [0.5, 1.0])
    def test_jitter_stays_in_bounds_and_varies(self, jitter: float) -> None:
        policy = RetryPolicy(
            base_delay_seconds=8.0, max_delay_seconds=8.0, jitter=jitter
        )

        delays = [policy.delay_for(attempt=1) for _ in range(200)]

        assert all(8.0 * (1 - jitter) <= delay <= 8.0 for delay in delays)
        assert len(set(delays)) > 1

    def test_very_high_attempt_returns_capped_delay(self) -> None:
        policy = RetryPolicy(max_delay_seconds=60.0, jitter=0)

        assert policy.delay_for(attempt=1_000_000) == 60.0

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"base_delay_seconds": 0},
            {"base_delay_seconds": 10.0, "max_delay_seconds": 5.0},
            {"max_attempts": 0},
            {"jitter": -0.1},
            {"jitter": 1.1},
        ],
    )
    def test_rejects_invalid_configuration(self, kwargs: dict[str, float]) -> None:
        with pytest.raises(ValueError):
            RetryPolicy(**kwargs)
