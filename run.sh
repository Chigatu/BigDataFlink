#!/bin/sh
set -eu
cd "$(dirname "$0")"
./compose build jobmanager producer
./compose up -d --no-build taskmanager
./compose run --rm --no-deps producer
./check.sh
