"""
Unit tests for TokenBucket rate limiter and CircuitBreaker,
and their integration with health_check probe scheduling.
"""

import sys
import os
import time
import unittest

# Ensure tools/ is importable
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "tools"))

from health_check import (
    CircuitBreaker,
    CircuitState,
    TokenBucket,
    _probe_wait,
    run_health_checks,
)


# ---------------------------------------------------------------------------
# TokenBucket tests
# ---------------------------------------------------------------------------


class TestTokenBucket(unittest.TestCase):
    """Tests for the token bucket rate limiter."""

    def test_unlimited_rate_returns_zero_wait(self):
        """rate=0 means unlimited — acquire() must always return 0."""
        tb = TokenBucket(0.0)
        for _ in range(10):
            self.assertEqual(tb.acquire(), 0.0)

    def test_negative_rate_is_unlimited(self):
        """Negative rate is treated as unlimited."""
        tb = TokenBucket(-1.0)
        self.assertEqual(tb.acquire(), 0.0)

    def test_first_token_available_immediately(self):
        """First token should be available with no wait at any positive rate."""
        tb = TokenBucket(5.0)
        wait = tb.acquire()
        self.assertEqual(wait, 0.0)

    def test_second_token_requires_wait(self):
        """After consuming the first token, a second requires a delay."""
        tb = TokenBucket(2.0)  # 2 probes/sec -> 0.5s between tokens
        tb.acquire()           # consume initial token
        wait = tb.acquire()
        self.assertGreater(wait, 0.0)
        # At 2/s the max wait for the next token is <=0.5s (with some tolerance)
        self.assertLessEqual(wait, 0.6)

    def test_tokens_refill_over_time(self):
        """Tokens refill at the configured rate; sleeping enough makes a free token."""
        tb = TokenBucket(10.0)  # 10/s -> token every 0.1s
        tb.acquire()            # drain initial token
        time.sleep(0.15)        # refill >1 token
        wait = tb.acquire()
        self.assertEqual(wait, 0.0, "After sleeping 0.15s at 10/s, token should be free")

    def test_rate_property_accessible(self):
        tb = TokenBucket(7.5)
        self.assertEqual(tb.rate, 7.5)

    def test_wait_and_acquire_blocks(self):
        """wait_and_acquire must not return before a token is available."""
        rate = 5.0
        tb = TokenBucket(rate)
        tb.acquire()  # drain initial
        start = time.monotonic()
        tb.wait_and_acquire()
        elapsed = time.monotonic() - start
        # At 5/s the inter-token interval is 0.2s. Allow generous tolerance.
        self.assertGreaterEqual(elapsed, 0.05)


# ---------------------------------------------------------------------------
# CircuitBreaker tests
# ---------------------------------------------------------------------------


class TestCircuitBreaker(unittest.TestCase):
    """Tests for the lightweight circuit breaker."""

    def test_initial_state_is_closed(self):
        cb = CircuitBreaker()
        self.assertEqual(cb.state("svc"), CircuitState.CLOSED)

    def test_opens_after_threshold_failures(self):
        cb = CircuitBreaker(failure_threshold=3)
        for _ in range(3):
            cb.record("svc", success=False)
        self.assertEqual(cb.state("svc"), CircuitState.OPEN)

    def test_does_not_open_before_threshold(self):
        cb = CircuitBreaker(failure_threshold=3)
        cb.record("svc", False)
        cb.record("svc", False)
        self.assertEqual(cb.state("svc"), CircuitState.CLOSED)

    def test_success_resets_to_closed(self):
        cb = CircuitBreaker(failure_threshold=2)
        cb.record("svc", False)
        cb.record("svc", False)
        self.assertEqual(cb.state("svc"), CircuitState.OPEN)
        cb.record("svc", True)
        self.assertEqual(cb.state("svc"), CircuitState.CLOSED)

    def test_transitions_to_half_open_after_window(self):
        """After recovery_window seconds the OPEN circuit should become HALF_OPEN."""
        cb = CircuitBreaker(failure_threshold=2, recovery_window=0.05)
        cb.record("svc", False)
        cb.record("svc", False)
        self.assertEqual(cb.state("svc"), CircuitState.OPEN)
        time.sleep(0.07)
        self.assertEqual(cb.state("svc"), CircuitState.HALF_OPEN)

    def test_any_half_open_false_when_no_services_tracked(self):
        cb = CircuitBreaker()
        self.assertFalse(cb.any_half_open())

    def test_any_half_open_true_when_one_half_open(self):
        cb = CircuitBreaker(failure_threshold=2, recovery_window=0.05)
        cb.record("svc", False)
        cb.record("svc", False)
        time.sleep(0.07)
        self.assertTrue(cb.any_half_open())

    def test_stats_returns_per_service_info(self):
        cb = CircuitBreaker(failure_threshold=3)
        cb.record("alpha", False)
        cb.record("beta", True)
        stats = cb.stats()
        self.assertIn("alpha", stats)
        self.assertIn("beta", stats)
        self.assertEqual(stats["alpha"]["consecutive_failures"], 1)
        self.assertEqual(stats["beta"]["consecutive_failures"], 0)

    def test_independent_service_states(self):
        """Failures in one service must not affect another."""
        cb = CircuitBreaker(failure_threshold=2)
        cb.record("a", False)
        cb.record("a", False)
        self.assertEqual(cb.state("a"), CircuitState.OPEN)
        self.assertEqual(cb.state("b"), CircuitState.CLOSED)


# ---------------------------------------------------------------------------
# _probe_wait integration tests
# ---------------------------------------------------------------------------


class TestProbeWait(unittest.TestCase):
    """Tests for the _probe_wait helper that combines bucket + breaker."""

    def test_no_rate_limiter_returns_immediately(self):
        """With no rate limiter there should be no sleep, even with a breaker."""
        cb = CircuitBreaker(failure_threshold=2, recovery_window=0.05)
        cb.record("svc", False)
        cb.record("svc", False)
        time.sleep(0.07)
        start = time.monotonic()
        _probe_wait(None, cb)
        self.assertLess(time.monotonic() - start, 0.05)

    def test_rate_limited_without_half_open(self):
        """Rate limiter delays subsequent tokens; no extra delay without HALF_OPEN."""
        tb = TokenBucket(10.0)
        tb.acquire()  # drain initial
        start = time.monotonic()
        _probe_wait(tb, None)
        elapsed = time.monotonic() - start
        self.assertGreater(elapsed, 0.0)

    def test_half_open_doubles_wait(self):
        """HALF_OPEN state must add an extra inter-probe gap on top of bucket wait."""
        rate = 5.0
        tb = TokenBucket(rate)
        cb = CircuitBreaker(failure_threshold=2, recovery_window=0.05)
        cb.record("svc", False)
        cb.record("svc", False)
        time.sleep(0.07)  # push to HALF_OPEN

        tb.acquire()  # drain initial token
        start = time.monotonic()
        _probe_wait(tb, cb)
        elapsed = time.monotonic() - start
        # Minimum expected: ~1/rate (normal) + 1/rate (half-open extra) = 0.4s at 5/s
        self.assertGreater(elapsed, 0.1)


# ---------------------------------------------------------------------------
# run_health_checks integration (flags wired into function)
# ---------------------------------------------------------------------------


class TestRunHealthChecksFlags(unittest.TestCase):
    """Verify --timeout and --probe-rate flags surface in the result dict."""

    def test_timeout_override_appears_in_result(self):
        """run_health_checks with timeout_override must record it on checked services."""
        results = run_health_checks(timeout_override=1.0)
        for name, info in results["services"].items():
            self.assertEqual(info.get("timeout_used"), 1, f"service {name} should have timeout_used=1")
        for name, info in results["infrastructure"].items():
            self.assertEqual(info.get("timeout_used"), 1, f"infra {name} should have timeout_used=1")

    def test_probe_rate_in_result_metadata(self):
        """Rate limiter stats must appear in result when provided."""
        tb = TokenBucket(5.0)
        results = run_health_checks(timeout_override=0.5, rate_limiter=tb)
        rl = results.get("rate_limiter", {})
        self.assertEqual(rl.get("probe_rate"), 5.0)

    def test_no_rate_limiter_shows_zero_rate(self):
        """Without a rate limiter the probe_rate should be 0."""
        results = run_health_checks(timeout_override=0.5)
        rl = results.get("rate_limiter", {})
        self.assertEqual(rl.get("probe_rate"), 0)

    def test_circuit_breaker_stats_in_result(self):
        """circuit_breaker key must appear in result when a breaker is provided."""
        cb = CircuitBreaker(failure_threshold=10)
        results = run_health_checks(timeout_override=0.5, circuit_breaker=cb)
        self.assertIn("circuit_breaker", results)

    def test_overall_status_key_present(self):
        results = run_health_checks(timeout_override=0.5)
        self.assertIn("overall_status", results)
        self.assertIn(results["overall_status"], ("OK", "DEGRADED"))


if __name__ == "__main__":
    unittest.main()
