#!/bin/sh
set -eu
cd "$(dirname "$0")"
./compose run --rm --no-deps producer python monitor.py
./compose exec -T postgres psql -X -U lab -d lab -f /sql/02_check.sql
./compose run --rm --no-deps producer python verify.py
