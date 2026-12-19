#!/usr/bin/env bash
#
# Copyright (C) 2026 Antony Stubbs and contributors
#

# Test the artifact users actually get on a Kafka client it was not built against.
# Usage: bin/ci-built-against-default-run-on-kafka.sh <kafka-version> <unit|integration> [extra-maven-args...]
#
# The published jar is compiled ONCE, against the pom's default kafka.version. A user on a newer
# kafka-clients runs that jar with theirs on the classpath. The "compat: kafka 4.x" lanes do not
# test that: they pass -Dkafka.version to a build that recompiles, so they prove "compiled against
# X, run on X". A change in Kafka that still compiles from source but breaks an already-compiled
# class - a moved class, a changed method descriptor - passes those lanes and fails in the field,
# which is what astubbs/parallel-consumer#539 was.
#
# So this builds everything with no kafka.version override, then invokes the surefire or failsafe
# GOALS directly with the override. A goal invoked directly runs no lifecycle, so nothing is
# recompiled: the classes under test are the default-built ones and only the test classpath moves.
# Do not turn step 2 into a phase (`test`, `verify`) - that recompiles and this becomes a slower
# copy of the compat lanes, still green.
#
# After step 2 it reads the reports twice. bin/find-linkage-errors-in-test-reports.mjs names any
# test whose recorded failure is a linkage error - run even when step 2 failed, so a red run says
# WHY; its header states what that adds over Maven's exit code and what it cannot see. Then a grep
# proves the override reached every forked test JVM.
#
# shell-justified: it sequences two Maven invocations and greps their reports for one fixed string.
# The one check that parses XML is a Node script; this file does no parsing of its own.

set -euo pipefail

if [ "$#" -lt 2 ]; then
    echo "usage: $0 <kafka-version> <unit|integration> [extra-maven-args...]" >&2
    exit 2
fi
readonly KAFKA_VERSION="$1"
readonly SUITE="$2"
shift 2

# Keep in step with bin/ci-unit-test.sh and bin/ci-integration-test.sh, which own the reasoning.
readonly EXCLUDED_GROUPS=performance,chaos,quarantined,lincheck,soak,capacity

case "$SUITE" in
    unit)
        GOALS=(surefire:test)
        REPORT_DIR=surefire-reports
        ;;
    integration)
        GOALS=(failsafe:integration-test failsafe:verify)
        REPORT_DIR=failsafe-reports
        ;;
    *)
        echo "$0: suite must be 'unit' or 'integration' (got '${SUITE}')" >&2
        exit 2
        ;;
esac

echo "== step 1: build every module against the pom's default kafka.version, tests compiled but not run"
./mvnw --batch-mode \
  -Pci \
  clean install \
  -DskipTests \
  -Dmaven.javadoc.skip=true \
  -Dmaven.source.skip=true \
  -Dlombok.delombok.skip=true

echo "== step 2: run the ${SUITE} suite on kafka-clients ${KAFKA_VERSION}, without recompiling"
maven_status=0
./mvnw --batch-mode \
  -Pci \
  "${GOALS[@]}" \
  -Dkafka.version="${KAFKA_VERSION}" \
  -Dexcluded.groups="${EXCLUDED_GROUPS}" \
  "$@" || maven_status=$?

reports="$(find . -path "*/target/${REPORT_DIR}/TEST-*.xml" -not -path './.git/*' 2>/dev/null)"
if [ -n "$reports" ]; then
    linkage_status=0
    # shellcheck disable=SC2086 # word-split on purpose: one argument per report path
    node bin/find-linkage-errors-in-test-reports.mjs $reports || linkage_status=$?
    if [ "$linkage_status" -ne 0 ]; then
        exit "$linkage_status"
    fi
fi
if [ "$maven_status" -ne 0 ]; then
    echo "$0: FAILED - step 2 Maven run exited ${maven_status}" >&2
    exit "$maven_status"
fi

# Prove the override reached the forked test JVMs. Each report records the classpath its tests ran
# on; a run that silently kept the default client would be green and would have tested nothing new.
if [ -z "$reports" ]; then
    echo "$0: FAILED - step 2 produced no ${REPORT_DIR} at all, so nothing was tested." >&2
    exit 1
fi
wrong="$(grep -L "kafka-clients-${KAFKA_VERSION}\.jar" $reports || true)"
if [ -n "$wrong" ]; then
    echo "$0: FAILED - these reports do not have kafka-clients-${KAFKA_VERSION}.jar on their classpath:" >&2
    printf '    %s\n' $wrong >&2
    exit 1
fi
echo "$0: every ${REPORT_DIR} report ran on kafka-clients-${KAFKA_VERSION}.jar ($(printf '%s\n' $reports | wc -l | tr -d ' ') reports)"
