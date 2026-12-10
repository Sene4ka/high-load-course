package ru.quipy.payments.logic

import io.micrometer.core.instrument.DistributionSummary
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import jakarta.annotation.PostConstruct
import org.springframework.stereotype.Component
import java.time.Duration
import java.util.concurrent.TimeUnit

@Component
class PaymentMetrics(
    private val registry: MeterRegistry,
) {
    private val queueWaitTimer = submissionStageTimer("queue_wait")
    private val createTimer = submissionStageTimer("aggregate_create")
    private val submissionUpdateTimer = submissionStageTimer("submission_update")
    private val firstAttemptBudgetTimer = durationHistogram("payment_first_attempt_deadline_remaining")
        .register(registry)
    private val providerAdmissionSentTimer = providerAdmissionTimer("sent")
    private val providerAdmissionNotSentTimer = providerAdmissionTimer("not_sent")
    private val completionQueueTimer = durationHistogram("payment_completion_queue_wait")
        .register(registry)

    fun recordQueueWait(enqueuedAtNanos: Long) {
        queueWaitTimer.record(System.nanoTime() - enqueuedAtNanos, TimeUnit.NANOSECONDS)
    }

    fun <T> timeAggregateCreate(action: () -> T): T = time(createTimer, action)

    fun <T> timeSubmissionUpdate(action: () -> T): T = time(submissionUpdateTimer, action)

    fun recordFirstAttemptDeadlineRemaining(remainingMillis: Long) {
        firstAttemptBudgetTimer.record(remainingMillis.coerceAtLeast(0), TimeUnit.MILLISECONDS)
    }

    fun recordProviderAdmissionWait(durationNanos: Long, sent: Boolean) {
        val timer = if (sent) providerAdmissionSentTimer else providerAdmissionNotSentTimer
        timer.record(durationNanos, TimeUnit.NANOSECONDS)
    }

    fun recordCompletionQueueWait(responseAtNanos: Long) {
        completionQueueTimer.record(System.nanoTime() - responseAtNanos, TimeUnit.NANOSECONDS)
    }

    private fun <T> time(timer: Timer, action: () -> T): T {
        val startedAtNanos = System.nanoTime()
        try {
            return action()
        } finally {
            timer.record(System.nanoTime() - startedAtNanos, TimeUnit.NANOSECONDS)
        }
    }

    private fun submissionStageTimer(stage: String): Timer =
        durationHistogram("payment_submission_stage_duration")
            .tag("stage", stage)
            .register(registry)

    private fun providerAdmissionTimer(outcome: String): Timer =
        durationHistogram("payment_provider_admission_wait")
            .tag("outcome", outcome)
            .register(registry)

    private fun durationHistogram(name: String): Timer.Builder =
        Timer.builder(name)
            .publishPercentileHistogram()
            .minimumExpectedValue(Duration.ofMillis(1))
            .maximumExpectedValue(Duration.ofSeconds(60))

    fun submitted() {
        registry.counter(
            "payment_flow_total",
            "stage", "submit",
            "outcome", "received",
            "reason", "none",
        ).increment()
    }

    fun rejected(reason: String = "unspecified") {
        registry.counter(
            "payment_flow_total",
            "stage", "submit",
            "outcome", "rejected",
            "reason", reason,
        ).increment()
    }

    fun processedSuccess() {
        registry.counter(
            "payment_flow_total",
            "stage", "process",
            "outcome", "success",
            "reason", "none",
        ).increment()
    }

    fun processedFailure(reason: String) {
        registry.counter(
            "payment_flow_total",
            "stage", "process",
            "outcome", reason,
            "reason", "none",
        ).increment()
    }

    fun retried(attempt: Int, reason: String) {
        registry.counter(
            "payment_retry_total",
            "attempt", attempt.toString(),
            "reason", reason,
        ).increment()
    }

    @PostConstruct
    fun initMetrics() {
        registry.counter("payment_retry_total", "attempt", "0", "reason", "init")
    }

    fun externalCall(durationMs: Long, outcome: String) {
        Timer.builder("payment_external_call_duration")
            .tag("outcome", outcome)
            .publishPercentiles(0.5, 0.9, 0.95, 0.99)
            .publishPercentileHistogram()
            .minimumExpectedValue(Duration.ofMillis(50))
            .maximumExpectedValue(Duration.ofSeconds(60))
            .register(registry)
            .record(durationMs, TimeUnit.MILLISECONDS)
    }

    fun attemptsPerPayment(attempts: Int, success: Boolean) {
        DistributionSummary.builder("payment_attempts_per_payment")
            .tag("result", if (success) "success" else "fail")
            .register(registry)
            .record(attempts.toDouble())
    }
}