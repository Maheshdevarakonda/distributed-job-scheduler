package com.scheduler;

import com.scheduler.service.RetryBackoff;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RetryBackoffUnitTest {

    @Test
    void doublesPerAttemptAndCapsAtMax() {
        assertThat(RetryBackoff.computeDelayMs(1, 1000, 5000)).isEqualTo(1000);
        assertThat(RetryBackoff.computeDelayMs(2, 1000, 5000)).isEqualTo(2000);
        assertThat(RetryBackoff.computeDelayMs(3, 1000, 5000)).isEqualTo(4000);
        assertThat(RetryBackoff.computeDelayMs(4, 1000, 5000)).isEqualTo(5000);
        assertThat(RetryBackoff.computeDelayMs(40, 1000, 5000)).isEqualTo(5000);
    }
}
