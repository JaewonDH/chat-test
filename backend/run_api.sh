#!/usr/bin/env bash
set -e
cd "$(dirname "$0")"
export PYTHONPATH="$PWD"
exec uvicorn api_server.main:app --host 0.0.0.0 --port 8000 --reload
