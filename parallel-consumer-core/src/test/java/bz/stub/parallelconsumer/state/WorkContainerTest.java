package bz.stub.parallelconsumer.state;

/*-
 * Copyright (C) 2020-2022 Confluent, Inc.
 * Modifications Copyright (C) 2026 Antony Stubbs and contributors
 */

import bz.stub.parallelconsumer.ManagedTruth;
import org.junit.jupiter.api.Test;

class WorkContainerTest {

    @Test
    void basics() {
        var workContainer = ModelUtils.createWorkFor(0);
        ManagedTruth.assertThat(workContainer).getDelayUntilRetryDue().isNotNegative();
    }
}
