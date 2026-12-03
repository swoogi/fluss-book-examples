"""Bound an observation by one monotonic deadline shared by all its queries."""
import time


def seconds_left(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Observation deadline reached")
    return remaining


def wait_until(name, read, matches, timeout, retry_on=()):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = read(deadline)
        except retry_on as error:
            last = f"{type(error).__name__}: {error}"
        else:
            if time.monotonic() < deadline and matches(last):
                return last
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(2, remaining))
    raise RuntimeError(f"Timed out after {timeout}s waiting for {name}; last={last}")
