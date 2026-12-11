#!/usr/bin/env python3
"""Root entry point for the Redis Sentinel quorum validator."""

from redis_sentinel_quorum_validator.cli import main


if __name__ == "__main__":
    raise SystemExit(main())
