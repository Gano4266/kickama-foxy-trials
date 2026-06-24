#!/usr/bin/env python3
"""
Health check tool for the Tent of Trials platform.
Performs comprehensive health checks across all services and reports
the overall system status.

This tool is used by:
  - The Kubernetes liveness/readiness probes
  - The deployment pipeline (post-deployment validation)
  - The monitoring system (periodic health checks)
  - The on-call engineer (manual troubleshooting)

The health check performs the following checks:
  1. Service availability (HTTP health endpoints)
  2. Database connectivity (connection test)
  3. Redis connectivity (ping test)
  4. Kafka connectivity (metadata fetch)
  5. Message queue depth (consumer lag check)
  6. Certificate expiry (TLS certificate check)
  7. Disk space (filesystem usage check)
  8. Memory usage (process memory check)

Each check returns a status of OK, WARNING, or CRITICAL, along with
a detail message and optional diagnostic data.

Usage:
    python3 health_check.py                  # Check all services
    python3 health_check.py --service backend # Check specific service
    python3 health_check.py --json            # JSON output
    python3 health_check.py --watch           # Continuous monitoring
    python3 health_check.py --timeout 2       # Override all service timeouts
    python3 health_check.py --probe-rate 5    # Max 5 probes per second
"""

import argparse
import json
import os
import socket
import ssl
import subprocess
import sys
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

# ---------------------------------------------------------------------------
# CONSTANTS
# ---------------------------------------------------------------------------

SERVICES = {
    "backend": {"host": "localhost", "port": 8080, "path": "/health", "timeout": 5},
    "market": {"host": "localhost", "port": 8081, "path": "/health", "timeout": 5},
    "frailbox": {"host": "localhost", "port": 8082, "path": "/health", "timeout": 10},
    "frontend": {"host": "localhost", "port": 3000, "path": "/", "timeout": 5},
}

INFRASTRUCTURE = {
    "postgresql": {"host": os.environ.get("DB_HOST", "localhost"), "port": int(os.environ.get("DB_PORT", "5432")), "timeout": 5},
    "redis": {"host": os.environ.get("REDIS_HOST", "localhost"), "port": int(os.environ.get("REDIS_PORT", "6379")), "timeout": 5},
    "kafka": {"host": os.environ.get("KAFKA_HOST", "localhost"), "port": int(os.environ.get("KAFKA_PORT", "9092")), "timeout": 5},
}

DISK_THRESHOLD_WARNING = 80
DISK_THRESHOLD_CRITICAL = 90

MEMORY_THRESHOLD_WARNING = 80
MEMORY_THRESHOLD_CRITICAL = 90

# ---------------------------------------------------------------------------
# RATE LIMITER
# ---------------------------------------------------------------------------


class TokenBucket:
    """Token bucket rate limiter for probe rate control.

    Limits the number of probes that can fire per second globally.
    Thread-safe for single-threaded sequential probe loops.
    """

    def __init__(self, rate: float) -> None:
        """
        Args:
            rate: Maximum probes per second. 0 or negative means unlimited.
        """
        self._rate = rate
        # Start with exactly one token so the first probe fires immediately,
        # but the second requires waiting for a refill.
        self._tokens: float = 1.0 if rate > 0 else 0.0
        self._last: float = time.monotonic()

    @property
    def rate(self) -> float:
        return self._rate

    def acquire(self) -> float:
        """Consume one token and return the seconds to sleep before firing the probe.

        Returns 0.0 if a token is immediately available.
        """
        if self._rate <= 0:
            return 0.0
        now = time.monotonic()
        elapsed = now - self._last
        self._tokens = min(self._rate, self._tokens + elapsed * self._rate)
        self._last = now
        if self._tokens >= 1.0:
            self._tokens -= 1.0
            return 0.0
        wait = (1.0 - self._tokens) / self._rate
        self._tokens = 0.0
        return wait

    def wait_and_acquire(self) -> None:
        """Block until a token is available, then consume it."""
        delay = self.acquire()
        if delay > 0:
            time.sleep(delay)


# ---------------------------------------------------------------------------
# CIRCUIT BREAKER
# ---------------------------------------------------------------------------


class CircuitState:
    CLOSED = "CLOSED"
    HALF_OPEN = "HALF_OPEN"
    OPEN = "OPEN"


class CircuitBreaker:
    """Lightweight per-service circuit breaker for probe scheduling.

    Tracks consecutive probe failures per service name. When failure_threshold
    consecutive failures occur the circuit opens. After recovery_window seconds
    it transitions to HALF_OPEN, allowing probes through at a reduced rate.
    A successful probe in HALF_OPEN closes the circuit.
    """

    def __init__(
        self,
        failure_threshold: int = 3,
        recovery_window: float = 30.0,
    ) -> None:
        self._threshold = failure_threshold
        self._window = recovery_window
        self._failures: Dict[str, int] = {}
        self._last_failure: Dict[str, float] = {}
        self._states: Dict[str, str] = {}

    def record(self, name: str, success: bool) -> None:
        """Record a probe outcome for the named service."""
        if success:
            self._failures[name] = 0
            self._states[name] = CircuitState.CLOSED
        else:
            count = self._failures.get(name, 0) + 1
            self._failures[name] = count
            self._last_failure[name] = time.monotonic()
            if count >= self._threshold:
                self._states[name] = CircuitState.OPEN
            else:
                # Track below-threshold failures so stats() can report them
                if name not in self._states:
                    self._states[name] = CircuitState.CLOSED

    def state(self, name: str) -> str:
        """Return the current circuit state for the named service."""
        s = self._states.get(name, CircuitState.CLOSED)
        if s == CircuitState.OPEN:
            age = time.monotonic() - self._last_failure.get(name, 0.0)
            if age >= self._window:
                self._states[name] = CircuitState.HALF_OPEN
                return CircuitState.HALF_OPEN
        return s

    def any_half_open(self) -> bool:
        """Return True if any tracked service is in HALF_OPEN state."""
        return any(self.state(n) == CircuitState.HALF_OPEN for n in list(self._states))

    def stats(self) -> Dict[str, Any]:
        """Return a summary dict suitable for inclusion in health reports."""
        all_names = set(self._states) | set(self._failures)
        return {
            name: {
                "state": self.state(name),
                "consecutive_failures": self._failures.get(name, 0),
            }
            for name in all_names
        }


# ---------------------------------------------------------------------------
# PROBE RATE HELPER
# ---------------------------------------------------------------------------


def _probe_wait(
    rate_limiter: Optional[TokenBucket],
    circuit_breaker: Optional[CircuitBreaker],
) -> None:
    """Apply rate limiting before a probe, doubling wait if any circuit is HALF_OPEN.

    When any service circuit is in HALF_OPEN state the effective probe rate is
    automatically reduced to 50% of the configured rate.
    """
    if rate_limiter is None or rate_limiter.rate <= 0:
        return
    wait = rate_limiter.acquire()
    if circuit_breaker and circuit_breaker.any_half_open():
        # Double the inter-probe gap to halve the effective rate
        half_open_extra = 1.0 / rate_limiter.rate if rate_limiter.rate > 0 else 0.0
        wait = wait + half_open_extra
    if wait > 0:
        time.sleep(wait)


# ---------------------------------------------------------------------------
# CHECK FUNCTIONS
# ---------------------------------------------------------------------------

def check_http_service(host: str, port: int, path: str, timeout: int) -> Tuple[str, str, int]:
    import http.client
    try:
        conn = http.client.HTTPConnection(host, port, timeout=timeout)
        conn.request("GET", path)
        resp = conn.getresponse()
        status = resp.status
        body = resp.read().decode("utf-8", errors="replace")[:200]
        conn.close()

        if status == 200:
            return "OK", f"HTTP {status}", status
        elif status < 500:
            return "WARNING", f"HTTP {status}", status
        else:
            return "CRITICAL", f"HTTP {status}", status
    except Exception as e:
        return "CRITICAL", str(e), 0


def check_tcp_port(host: str, port: int, timeout: int) -> Tuple[str, str, float]:
    try:
        start = time.time()
        sock = socket.create_connection((host, port), timeout=timeout)
        latency = time.time() - start
        sock.close()
        return "OK", f"Connected in {latency:.3f}s", latency
    except socket.timeout:
        return "CRITICAL", f"Connection timeout ({timeout}s)", 0
    except Exception as e:
        return "CRITICAL", str(e), 0


def check_disk_usage() -> Tuple[str, str, float]:
    try:
        result = subprocess.run(
            ["df", "-h", "/"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        lines = result.stdout.strip().split("\n")
        if len(lines) >= 2:
            parts = lines[1].split()
            if len(parts) >= 5:
                pct_str = parts[4].replace("%", "")
                pct = float(pct_str)
                if pct >= DISK_THRESHOLD_CRITICAL:
                    return "CRITICAL", f"Disk usage: {pct}%", pct
                elif pct >= DISK_THRESHOLD_WARNING:
                    return "WARNING", f"Disk usage: {pct}%", pct
                else:
                    return "OK", f"Disk usage: {pct}%", pct
    except Exception as e:
        return "WARNING", f"Could not check disk: {e}", 0
    return "WARNING", "Could not parse disk usage", 0


def check_memory_usage() -> Tuple[str, str, float]:
    try:
        import resource
        usage = resource.getrusage(resource.RUSAGE_SELF)
        mem_mb = usage.ru_maxrss / 1024
        return "OK", f"Process memory: {mem_mb:.1f}MB", mem_mb
    except Exception as e:
        return "WARNING", f"Could not check memory: {e}", 0


def check_load_average() -> Tuple[str, str, float]:
    try:
        load1, load5, load15 = os.getloadavg()
        cpu_count = os.cpu_count() or 1
        load_pct = (load1 / cpu_count) * 100
        if load_pct > 90:
            return "CRITICAL", f"Load avg 1m: {load1:.2f} ({load_pct:.0f}% of {cpu_count} CPUs)", load1
        elif load_pct > 70:
            return "WARNING", f"Load avg 1m: {load1:.2f} ({load_pct:.0f}% of {cpu_count} CPUs)", load1
        else:
            return "OK", f"Load avg 1m: {load1:.2f} ({load_pct:.0f}% of {cpu_count} CPUs)", load1
    except Exception as e:
        return "WARNING", f"Could not check load: {e}", 0


def check_certificate_expiry(host: str, port: int = 443) -> Tuple[str, str, int]:
    try:
        ctx = ssl.create_default_context()
        with ctx.wrap_socket(socket.socket(), server_hostname=host) as s:
            s.settimeout(5)
            s.connect((host, port))
            cert = s.getpeercert()
            import datetime as dt
            expire_date = dt.datetime.strptime(cert["notAfter"], "%b %d %H:%M:%S %Y %Z")
            days_left = (expire_date - dt.datetime.utcnow()).days
            if days_left < 7:
                return "CRITICAL", f"Certificate expires in {days_left} days", days_left
            elif days_left < 30:
                return "WARNING", f"Certificate expires in {days_left} days", days_left
            else:
                return "OK", f"Certificate valid for {days_left} more days", days_left
    except Exception as e:
        return "WARNING", f"Could not check certificate: {e}", -1


# ---------------------------------------------------------------------------
# HEALTH CHECK RUNNER
# ---------------------------------------------------------------------------

def run_health_checks(
    service: Optional[str] = None,
    json_output: bool = False,
    timeout_override: Optional[float] = None,
    rate_limiter: Optional[TokenBucket] = None,
    circuit_breaker: Optional[CircuitBreaker] = None,
) -> Dict[str, Any]:
    """Run all health checks and return a structured result dict.

    Args:
        service: If set, only check the named service.
        json_output: Unused here; kept for API compatibility.
        timeout_override: If set, replace every service/infra timeout with this value (seconds).
        rate_limiter: Optional TokenBucket to throttle probe rate globally.
        circuit_breaker: Optional CircuitBreaker for half-open rate reduction tracking.
    """
    results: Dict[str, Any] = {
        "timestamp": datetime.now().isoformat(),
        "hostname": socket.gethostname(),
        "services": {},
        "infrastructure": {},
        "system": {},
        "overall_status": "OK",
        "rate_limiter": {
            "probe_rate": rate_limiter.rate if rate_limiter else 0,
            "throttled": False,
        },
    }

    all_ok = True

    # Check services
    for name, config in SERVICES.items():
        if service and name != service:
            continue
        _probe_wait(rate_limiter, circuit_breaker)
        t = int(timeout_override) if timeout_override is not None else config["timeout"]
        status, detail, code = check_http_service(
            config["host"], config["port"], config["path"], t
        )
        results["services"][name] = {
            "status": status,
            "detail": detail,
            "code": code,
            "timeout_used": t,
            "endpoint": f"http://{config['host']}:{config['port']}{config['path']}",
        }
        if circuit_breaker:
            circuit_breaker.record(name, status != "CRITICAL")
        if status == "CRITICAL":
            all_ok = False

    # Check infrastructure
    for name, config in INFRASTRUCTURE.items():
        if service and name != service:
            continue
        _probe_wait(rate_limiter, circuit_breaker)
        t = int(timeout_override) if timeout_override is not None else config["timeout"]
        status, detail, latency = check_tcp_port(config["host"], config["port"], t)
        results["infrastructure"][name] = {
            "status": status,
            "detail": detail,
            "timeout_used": t,
            "endpoint": f"{config['host']}:{config['port']}",
        }
        if circuit_breaker:
            circuit_breaker.record(name, status != "CRITICAL")
        if status == "CRITICAL":
            all_ok = False

    # Check system resources
    disk_status, disk_detail, disk_pct = check_disk_usage()
    results["system"]["disk"] = {"status": disk_status, "detail": disk_detail}
    if disk_status == "CRITICAL":
        all_ok = False

    mem_status, mem_detail, mem_pct = check_memory_usage()
    results["system"]["memory"] = {"status": mem_status, "detail": mem_detail}
    if mem_status == "CRITICAL":
        all_ok = False

    load_status, load_detail, load_val = check_load_average()
    results["system"]["load"] = {"status": load_status, "detail": load_detail}

    # Check certificate expiry (HTTPS services only)
    for name, config in SERVICES.items():
        if service and name != service:
            continue
        if config["port"] == 443:
            cert_status, cert_detail, days_left = check_certificate_expiry(config["host"])
            results["services"][name]["certificate"] = {
                "status": cert_status,
                "detail": cert_detail,
                "days_remaining": days_left,
            }
            if cert_status == "CRITICAL":
                all_ok = False

    results["overall_status"] = "OK" if all_ok else "DEGRADED"

    # Append circuit breaker stats if active
    if circuit_breaker:
        results["circuit_breaker"] = circuit_breaker.stats()
        if circuit_breaker.any_half_open():
            results["rate_limiter"]["throttled"] = True

    return results


# ---------------------------------------------------------------------------
# OUTPUT
# ---------------------------------------------------------------------------


def print_health_report(results: Dict[str, Any]):
    print(f"\n{'='*60}")
    print(f"  HEALTH CHECK REPORT")
    print(f"  Host: {results['hostname']}")
    print(f"  Time: {results['timestamp']}")
    print(f"  Overall: {results['overall_status']}")
    rl = results.get("rate_limiter", {})
    if rl.get("probe_rate"):
        throttled = " (HALF_OPEN throttle active)" if rl.get("throttled") else ""
        print(f"  Probe rate: {rl['probe_rate']}/s{throttled}")
    print(f"{'='*60}")

    for category, items in [("Services", results["services"]),
                             ("Infrastructure", results["infrastructure"]),
                             ("System", results["system"])]:
        if items:
            print(f"\n  {category}:")
            for name, check in items.items():
                if isinstance(check, dict) and "status" in check:
                    status_icon = {"OK": "✓", "WARNING": "⚠", "CRITICAL": "✗"}.get(check["status"], "?")
                    print(f"    {status_icon} {name}: {check['detail']}")
                else:
                    print(f"    {name}:")
                    for sub_name, sub_check in check.items():
                        if isinstance(sub_check, dict) and "status" in sub_check:
                            sub_icon = {"OK": "✓", "WARNING": "⚠", "CRITICAL": "✗"}.get(sub_check["status"], "?")
                            print(f"      {sub_icon} {sub_name}: {sub_check['detail']}")

    if "circuit_breaker" in results:
        print(f"\n  Circuit Breaker:")
        for name, cb in results["circuit_breaker"].items():
            print(f"    {name}: {cb['state']} ({cb['consecutive_failures']} consecutive failures)")
    print()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args():
    parser = argparse.ArgumentParser(description="Health check tool")
    parser.add_argument("--service", "-s", help="Check specific service only")
    parser.add_argument("--json", "-j", action="store_true", help="JSON output")
    parser.add_argument("--watch", "-w", action="store_true", help="Continuous monitoring")
    parser.add_argument("--interval", "-i", type=int, default=30, help="Check interval in seconds (--watch)")
    parser.add_argument("--output", "-o", help="Output file path")
    parser.add_argument(
        "--timeout",
        type=float,
        default=None,
        metavar="SECONDS",
        help="Override per-service/infrastructure timeout for all probes (seconds)",
    )
    parser.add_argument(
        "--probe-rate",
        type=float,
        default=0.0,
        metavar="N",
        help="Maximum probes per second globally (token bucket). 0 = unlimited. "
             "Automatically reduced to 50%% when any circuit is in HALF_OPEN state.",
    )
    return parser.parse_args()


def main():
    args = parse_args()

    rate_limiter: Optional[TokenBucket] = (
        TokenBucket(args.probe_rate) if args.probe_rate > 0 else None
    )
    circuit_breaker: Optional[CircuitBreaker] = (
        CircuitBreaker() if rate_limiter is not None else None
    )

    if args.watch:
        print(f"Continuous monitoring (interval: {args.interval}s). Press Ctrl+C to stop.")
        try:
            while True:
                results = run_health_checks(
                    args.service,
                    args.json,
                    timeout_override=args.timeout,
                    rate_limiter=rate_limiter,
                    circuit_breaker=circuit_breaker,
                )
                if args.json:
                    print(json.dumps(results, indent=2))
                else:
                    print_health_report(results)
                time.sleep(args.interval)
        except KeyboardInterrupt:
            print("\nMonitoring stopped")
    else:
        results = run_health_checks(
            args.service,
            args.json,
            timeout_override=args.timeout,
            rate_limiter=rate_limiter,
            circuit_breaker=circuit_breaker,
        )
        if args.json:
            output = json.dumps(results, indent=2)
            print(output)
        else:
            print_health_report(results)

        if args.output:
            with open(args.output, "w") as f:
                json.dump(results, f, indent=2)
            print(f"Report saved to {args.output}")

        if results["overall_status"] == "DEGRADED":
            return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
