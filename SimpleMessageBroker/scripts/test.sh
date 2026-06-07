#!/usr/bin/env sh
set -eu

BUILD_DIR="${TMPDIR:-/tmp}/simple-message-broker-test"

mkdir -p "$BUILD_DIR"
javac -encoding UTF-8 -d "$BUILD_DIR" src/broker/*.java test/broker/*.java
java -Dfile.encoding=UTF-8 -cp "$BUILD_DIR" broker.BrokerIntegrationTest
