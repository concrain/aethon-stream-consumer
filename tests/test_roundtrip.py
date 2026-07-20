"""TOMBSTONE (2026-07-20) — the 2 tests that lived here could never fail.

They had an unconditionally-skipping fixture and EMPTY bodies (docstring only):
green-badge theater, worse than no tests (testing visiondoc Guiding Principle 6:
"a test that doesn't work is a blind spot").

Real XADD -> XREADGROUP -> ACK roundtrip tests belong to the real-infra L2 layer
(system-wide-testing-strategy-visiondoc v5, NEW item #10): connect via
os.environ["REDIS_URL"] from env-topology (source brain/claude/env.sh), no
silent defaults, and skip-all counts as FAILURE at L2.

This file may be deleted outright — kept only because the session that removed
the fake tests could not delete files. Delete me: rm tests/test_roundtrip.py
"""
