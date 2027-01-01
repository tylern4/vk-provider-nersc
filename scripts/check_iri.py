#!/usr/bin/env python3
"""Verify NERSC IRI Facility API v2 connectivity and bearer token readiness.

Uses only the Python 3 standard library (zero third-party dependencies).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any


DEFAULT_ENDPOINT = "https://api.iri.nersc.gov/api/v2"
DEFAULT_TOKEN_PATH = Path.home() / ".ssh" / "nersc-token"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Check NERSC IRI Facility API v2 public resource discovery and "
            "authenticated account endpoints using a static bearer token."
        )
    )
    parser.add_argument(
        "token_path",
        nargs="?",
        type=Path,
        help=(
            "Optional path to a NERSC bearer token file. "
            "Overridden by --token-file."
        ),
    )
    parser.add_argument(
        "--token-file",
        dest="token_file",
        type=Path,
        help=(
            "Path to a file containing the NERSC IRI bearer token "
            "(defaults to IRI_API_TOKEN env var or ~/.ssh/nersc-token)."
        ),
    )
    parser.add_argument(
        "--endpoint",
        default=os.environ.get("IRI_API_ENDPOINT", DEFAULT_ENDPOINT),
        help=(
            "IRI API v2 base URL "
            f"(default: IRI_API_ENDPOINT or {DEFAULT_ENDPOINT})."
        ),
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=20.0,
        help="HTTP request timeout in seconds (default: 20).",
    )
    parser.add_argument(
        "--show-token",
        action="store_true",
        help="Print the full bearer token instead of a redacted summary.",
    )
    return parser.parse_args()


def redact_token(token: str) -> str:
    if len(token) <= 16:
        return "<short token>"
    return f"{token[:12]}...{token[-8:]}"


def resolve_token(args: argparse.Namespace) -> tuple[str, str]:
    explicit_file = args.token_file or args.token_path
    if explicit_file is not None:
        resolved = explicit_file.expanduser().resolve()
        return read_token_file(resolved), f"file:{resolved}"

    env_token = os.environ.get("IRI_API_TOKEN", "").strip()
    if env_token:
        return env_token, "env:IRI_API_TOKEN"

    env_file = os.environ.get("IRI_TOKEN_FILE", "").strip()
    if env_file:
        resolved = Path(env_file).expanduser().resolve()
        return read_token_file(resolved), f"file:{resolved} (from IRI_TOKEN_FILE)"

    resolved = DEFAULT_TOKEN_PATH.expanduser().resolve()
    if not resolved.exists():
        raise SystemExit(
            f"Bearer token not found at {resolved} and IRI_API_TOKEN is unset.\n\n"
            "Provide a NERSC IRI bearer token via one of:\n"
            "  1. --token-file /path/to/nersc-token\n"
            "  2. export IRI_API_TOKEN='<bearer-token>'\n"
            "  3. Save the token to ~/.ssh/nersc-token (chmod 600 ~/.ssh/nersc-token)"
        )
    return read_token_file(resolved), f"file:{resolved}"


def read_token_file(path: Path) -> str:
    if not path.exists():
        raise SystemExit(f"Token file not found: {path}")
    try:
        token = path.read_text(encoding="utf-8").strip()
    except OSError as err:
        raise SystemExit(f"Could not read token file {path}: {err}") from err
    if not token:
        raise SystemExit(f"Token file is empty: {path}")
    return token


def request_json(
    url: str,
    *,
    method: str = "GET",
    token: str | None = None,
    body: dict[str, Any] | None = None,
    timeout: float = 20.0,
) -> tuple[int, Any]:
    headers = {
        "Accept": "application/json",
        "User-Agent": "vk-provider-nersc-check-iri/1.0",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"

    payload: bytes | None = None
    if body is not None:
        payload = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=payload, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            data = json.loads(raw) if raw.strip() else None
            return resp.status, data
    except urllib.error.HTTPError as err:
        detail = ""
        try:
            detail = err.read().decode("utf-8", errors="replace").strip()
        except Exception:
            detail = ""
        msg = f"{method} {url} failed with HTTP {err.code}"
        if detail:
            msg = f"{msg}: {detail}"
        raise RuntimeError(msg) from err
    except urllib.error.URLError as err:
        raise RuntimeError(f"{method} {url} failed: {err.reason}") from err
    except json.JSONDecodeError as err:
        raise RuntimeError(f"{method} {url} returned invalid JSON: {err}") from err


def fetch_filesystem_resources(
    endpoint: str, timeout: float
) -> tuple[str, list[dict[str, Any]]]:
    url = f"{endpoint}/filesystem/resources"
    try:
        _, data = request_json(url, method="POST", body={}, timeout=timeout)
        return "POST /filesystem/resources", normalize_resources(data)
    except RuntimeError as post_err:
        try:
            _, data = request_json(url, method="GET", timeout=timeout)
            return "GET /filesystem/resources (fallback)", normalize_resources(data)
        except RuntimeError:
            raise post_err


def normalize_resources(data: Any) -> list[dict[str, Any]]:
    items = data.get("resources", data) if isinstance(data, dict) else data
    if not isinstance(items, list):
        return []
    return [item for item in items if isinstance(item, dict)]


def format_resource_line(res: dict[str, Any]) -> str:
    name = res.get("name", "<unnamed>")
    res_id = res.get("id", "<no-id>")
    group = res.get("group") or "-"
    status = res.get("current_status") or res.get("status") or "-"
    return f"  - {name} (id={res_id}, group={group}, status={status})"


def main() -> int:
    args = parse_args()
    endpoint = args.endpoint.rstrip("/")
    if not endpoint.startswith(("http://", "https://")):
        raise SystemExit(f"Invalid --endpoint URL: {endpoint}")

    token, token_source = resolve_token(args)

    print(f"IRI API Endpoint: {endpoint}")
    print(f"Token Source:     {token_source}")
    if args.show_token:
        print(f"Bearer Token:     {token}")
    else:
        print(f"Bearer Token:     {redact_token(token)}")

    try:
        _, compute_raw = request_json(
            f"{endpoint}/compute/resources", method="GET", timeout=args.timeout
        )
        compute_resources = normalize_resources(compute_raw)

        fs_method, fs_resources = fetch_filesystem_resources(endpoint, args.timeout)

        _, whoami = request_json(
            f"{endpoint}/account/whoami",
            method="GET",
            token=token,
            timeout=args.timeout,
        )
        _, projects = request_json(
            f"{endpoint}/account/projects",
            method="GET",
            token=token,
            timeout=args.timeout,
        )
    except RuntimeError as err:
        print(f"\n[ERROR] IRI readiness check failed: {err}", file=sys.stderr)
        return 1

    print(f"\nCompute Resources (GET /compute/resources, count={len(compute_resources)}):")
    for res in compute_resources:
        print(format_resource_line(res))

    print(f"\nFilesystem Resources ({fs_method}, count={len(fs_resources)}):")
    for res in fs_resources:
        print(format_resource_line(res))

    print("\nAccount (GET /account/whoami):")
    print(json.dumps(whoami, indent=2, sort_keys=True))

    print("\nProjects (GET /account/projects):")
    print(json.dumps(projects, indent=2, sort_keys=True))

    print("\nReadiness Summary:")
    compute_names = {str(r.get("name", "")).lower() for r in compute_resources}
    fs_names = {str(r.get("name", "")).lower() for r in fs_resources}
    print(
        f"  Compute discovery:    OK ({len(compute_resources)} resource(s); "
        f"'jobs' present={'yes' if 'jobs' in compute_names else 'no'})"
    )
    print(
        f"  Filesystem discovery: OK ({len(fs_resources)} resource(s); "
        f"'scratch' present={'yes' if 'scratch' in fs_names else 'no'})"
    )
    print("  Account whoami:       OK")
    print("  Account projects:     OK")
    print("  Status:               READY")
    return 0


if __name__ == "__main__":
    sys.exit(main())
