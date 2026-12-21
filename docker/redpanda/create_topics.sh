#!/usr/bin/env sh
set -eu

python -c 'from scripts.prepare import create_topics; create_topics()'
