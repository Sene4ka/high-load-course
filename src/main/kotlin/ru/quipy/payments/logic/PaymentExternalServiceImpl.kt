package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import okhttp3.HttpUrl.Companion.toHttpUrl
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.core.exceptions.DuplicateEventIdException
import ru.quipy.database.EventStore
import ru.quipy.domain.EventRecord
import ru.quipy.mapper.EventMapper
import ru.quipy.payments.api.AGGREGATE_PAYMENT_EVENTS_TABLE
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.api.PaymentProcessedEvent
import ru.quipy.payments.api.PaymentSubmittedEvent
import java.io.IOException
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletionException
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingDeque
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.Semaphore
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val paymentMetrics: PaymentMetrics,
    private val eventStore: EventStore,
    private val eventMapper: EventMapper,
    private val appendResultDirectly: Boolean,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()

        private const val ATTEMPT_TIMEOUT_MS = 30_000L
        private const val MIN_ATTEMPT_MS = 10_000L
        private const val SAFETY_MARGIN_MS = 100L
        private const val NETWORK_MARGIN_MS = 400L
        private const val MAX_ATTEMPTS = 3
        private const val BASE_BACKOFF_MS = 50L
        private const val MAX_BACKOFF_MS = 500L
        private const val FIRST_SUBMISSION_VERSION = 2L
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests
    private val first429Logged = AtomicBoolean(false)

    private val processUrl = "http://$paymentProviderHostPort/external/process".toHttpUrl()
    private val client = HttpClient.newBuilder()
        .connectTimeout(Duration.ofMillis(500))
        .build()

    private val inFlight = Semaphore(properties.parallelRequests)
    private val rateLimiter = SlidingWindowRateLimiter(
        rate = properties.rateLimitPerSec.toLong(),
        window = Duration.ofSeconds(1),
    )

    private val retryScheduler = ScheduledThreadPoolExecutor(
        4, NamedThreadFactory("payment-retry-$accountName"),
    ).apply {
        removeOnCancelPolicy = true
    }
    private val completionExecutor = ThreadPoolExecutor(
        50,
        50,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingDeque<Runnable>(5000),
        NamedThreadFactory("payment-completion-$accountName"),
        ThreadPoolExecutor.AbortPolicy(),
    )

    private sealed interface AttemptResult {
        data class Success(val message: String?) : AttemptResult
        data class Retryable(val reason: String, val retryAfterMs: Long? = null) : AttemptResult
        data class Fatal(val reason: String) : AttemptResult
    }

    private data class PaymentAttempt(
        val submission: PaymentSubmittedEvent,
        val amount: Int,
        val deadline: Long,
    )

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        logger.warn("[$accountName] Submitting payment request for payment $paymentId")

        val transactionId = UUID.randomUUID()

        // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
        // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
        val submission = paymentESService.update(paymentId) {
            it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
        }

        logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")

        attemptAsync(PaymentAttempt(submission, amount, deadline), attempt = 1)
    }

    private fun attemptAsync(
        payment: PaymentAttempt,
        attempt: Int,
        admissionStartedAtNanos: Long? = null,
    ) {
        val paymentId = payment.submission.paymentId
        val transactionId = payment.submission.transactionId
        val admissionStart = admissionStartedAtNanos ?: System.nanoTime()
        val remainingUntilDeadline = payment.deadline - now()
        if (attempt == 1 && admissionStartedAtNanos == null) {
            paymentMetrics.recordFirstAttemptDeadlineRemaining(remainingUntilDeadline)
        }
        val remaining = remainingUntilDeadline - SAFETY_MARGIN_MS
        if (remaining < MIN_ATTEMPT_MS || attempt > MAX_ATTEMPTS) {
            paymentMetrics.recordProviderAdmissionWait(System.nanoTime() - admissionStart, sent = false)
            finalizePayment(payment, false,
                if (attempt > MAX_ATTEMPTS) "max attempts" else "deadline exceeded")
            return
        }
        if (!inFlight.tryAcquire()) {
            retryScheduler.schedule({
                attemptAsync(payment, attempt, admissionStart)
            }, 50, TimeUnit.MILLISECONDS)
            return
        }

        if (!rateLimiter.tick()) {
            inFlight.release()

            retryScheduler.schedule({
                attemptAsync(payment, attempt, admissionStart)
            }, 10, TimeUnit.MILLISECONDS)
            return
        }

        val timeoutMs = minOf(ATTEMPT_TIMEOUT_MS, remaining)
        val startedAt = System.nanoTime()
        val call = try {
            val url = processUrl.newBuilder()
                .addQueryParameter("serviceName", serviceName)
                .addQueryParameter("token", token)
                .addQueryParameter("accountName", accountName)
                .addQueryParameter("transactionId", transactionId.toString())
                .addQueryParameter("paymentId", paymentId.toString())
                .addQueryParameter("amount", payment.amount.toString())
                .addQueryParameter("timeout", Duration.ofMillis(timeoutMs - NETWORK_MARGIN_MS).toString())
                .build()
            val request = HttpRequest.newBuilder(url.toUri())
                .timeout(Duration.ofMillis(timeoutMs))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build()
            val admissionWaitNanos = System.nanoTime() - admissionStart
            client.sendAsync(request, HttpResponse.BodyHandlers.ofString()).also {
                paymentMetrics.recordProviderAdmissionWait(admissionWaitNanos, sent = true)
            }
        } catch (e: RuntimeException) {
            inFlight.release()
            paymentMetrics.recordProviderAdmissionWait(System.nanoTime() - admissionStart, sent = false)
            logger.error("[$accountName] Could not start HTTP call for payment $paymentId (${e.javaClass.simpleName})")
            paymentMetrics.externalCall(elapsedMillis(startedAt), "http_client_error")
            finalizePayment(payment, false, "http_client_error")
            return
        }

        // Keep the timeout active until the response body has been received.
        val cancellation = retryScheduler.schedule({ call.cancel(true) }, timeoutMs, TimeUnit.MILLISECONDS)
        call.whenComplete { response, failure ->
            val responseAtNanos = System.nanoTime()
            cancellation.cancel(false)
            val elapsedMs = TimeUnit.NANOSECONDS.toMillis(responseAtNanos - startedAt)

            // Release the in-flight permit as soon as the HTTP response arrives,
            // not inside the completion task - otherwise completions backing up
            // in completionExecutor starve new attempts and deadlines expire.
            inFlight.release()

            val completionTask = Runnable {
                try {
                    paymentMetrics.recordCompletionQueueWait(responseAtNanos)
                    val result = if (failure == null) {
                        classifyResponse(response, transactionId)
                    } else {
                        classifyFailure(failure, paymentId, transactionId, attempt)
                    }
                    paymentMetrics.externalCall(elapsedMs, outcomeTag(result))
                    completeAttempt(payment, attempt, result)
                } catch (e: Exception) {
                    logger.error("[$accountName] Could not complete payment $paymentId, txId: $transactionId", e)
                    finalizePayment(payment, false, "completion_error")
                }
            }

            try {
                completionExecutor.execute(completionTask)
            } catch (e: RejectedExecutionException) {
                // Completion queue is saturated - run inline in the HTTP callback
                // thread so the payment still reaches a terminal state.
                logger.warn("[$accountName] Completion queue full, running inline for payment $paymentId")
                completionTask.run()
            }
        }
    }

    private fun completeAttempt(
        payment: PaymentAttempt, attempt: Int, result: AttemptResult,
    ) {
        when (result) {
            is AttemptResult.Success -> finalizePayment(payment, true, result.message)
            is AttemptResult.Fatal -> finalizePayment(payment, false, result.reason)
            is AttemptResult.Retryable -> {
                val delay = result.retryAfterMs ?: backoff(result.reason, attempt)
                if (attempt >= MAX_ATTEMPTS || delay > payment.deadline - now() - SAFETY_MARGIN_MS - MIN_ATTEMPT_MS) {
                    finalizePayment(payment, false, result.reason)
                } else {
                    paymentMetrics.retried(attempt + 1, result.reason)
                    retryScheduler.schedule({
                        attemptAsync(payment, attempt + 1)
                    }, delay, TimeUnit.MILLISECONDS)
                }
            }
        }
    }

    private fun classifyFailure(
        failure: Throwable, paymentId: UUID, transactionId: UUID, attempt: Int,
    ): AttemptResult {
        val cause = (failure as? CompletionException)?.cause ?: failure
        return when (cause) {
            is HttpTimeoutException, is CancellationException -> AttemptResult.Retryable("client_timeout")
            is IOException -> {
                logger.warn("[$accountName] IO failure, payment=$paymentId, txId=$transactionId, attempt=$attempt", cause)
                AttemptResult.Retryable("io_error")
            }
            else -> {
                logger.error("[$accountName] HTTP call failed, payment=$paymentId, txId=$transactionId", cause)
                AttemptResult.Fatal("http_client_error")
            }
        }
    }

    private fun elapsedMillis(startedAt: Long) = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)

    private fun classifyResponse(response: HttpResponse<String>, transactionId: UUID): AttemptResult {
        val code = response.statusCode()
        return when {
            code == 429 -> {
                val retryAfter = response.headers().firstValue("Retry-After").orElse(null)

                if (first429Logged.compareAndSet(false, true)) {
                    logger.warn(
                        "Provider 429: account={}, rateLimit={}, parallelLimit={}, " +
                                "retryAfter={}, body={}",
                        accountName,
                        rateLimitPerSec,
                        parallelRequests,
                        retryAfter,
                        response.body(),
                    )
                }

                AttemptResult.Retryable(
                    "http_429",
                    parseRetryAfter(retryAfter),
                )
            }
            code == 500 || code == 502 || code == 503 || code == 504 -> AttemptResult.Retryable("http_$code")
            code == 408 -> AttemptResult.Retryable("server_timeout")
            code in 400..499 -> AttemptResult.Fatal("http_$code")
            else -> {
                val body = try {
                    mapper.readValue(response.body(), ExternalSysResponse::class.java)
                } catch (e: IOException) {
                    logger.error("[$accountName] [ERROR] Parse failed, txId: $transactionId", e)
                    null
                }
                when {
                    body == null -> AttemptResult.Fatal("parse_error")
                    body.result -> AttemptResult.Success(body.message)
                    isTemporary(body.message) -> AttemptResult.Retryable("temporary")
                    else -> AttemptResult.Fatal(body.message ?: "unknown")
                }
            }
        }
    }

    private fun finalizePayment(payment: PaymentAttempt, success: Boolean, reason: String?) {
        val submission = payment.submission
        try {
            if (appendResultDirectly && submission.version == FIRST_SUBMISSION_VERSION) {
                if (!appendResult(payment, success, reason)) return
            } else {
                paymentESService.update(submission.paymentId) {
                    it.logProcessing(success, now(), submission.transactionId, reason = reason)
                }
            }
        } catch (e: Exception) {
            if (e is InterruptedException) Thread.currentThread().interrupt()
            logger.error("[$accountName] Could not persist payment ${submission.paymentId}, txId: ${submission.transactionId}", e)
            paymentMetrics.processedFailure("result_persist_failed")
            return
        }
        if (success) paymentMetrics.processedSuccess()
        else paymentMetrics.processedFailure(reason ?: "unknown")
    }

    private fun appendResult(payment: PaymentAttempt, success: Boolean, reason: String?): Boolean {
        val submission = payment.submission
        val event = PaymentProcessedEvent(
            paymentId = submission.paymentId,
            success = success,
            orderId = submission.orderId,
            submittedAt = submission.startedAt,
            processedAt = now(),
            amount = payment.amount,
            transactionId = submission.transactionId,
            reason = reason,
            spentInQueueDuration = submission.spentInQueueDuration,
        )
        event.version = submission.version + 1
        val record = EventRecord(
            "${event.paymentId}-${event.version}",
            event.paymentId,
            event.version,
            event.name,
            eventMapper.eventToString<PaymentAggregate>(event),
            event.sagaContext,
        )

        try {
            eventStore.insertEventRecord(AGGREGATE_PAYMENT_EVENTS_TABLE, record)
        } catch (e: DuplicateEventIdException) {
            val storedRecord = eventStore.findEventRecordsWithAggregateVersionGraterThan(
                AGGREGATE_PAYMENT_EVENTS_TABLE, submission.paymentId, submission.version,
            ).firstOrNull { it.id == record.id && it.eventTitle == event.name } ?: throw e
            val stored = eventMapper.toEvent(storedRecord.payload, PaymentProcessedEvent::class) as PaymentProcessedEvent
            if (stored.transactionId != event.transactionId || stored.success != event.success || stored.reason != event.reason) {
                throw e
            }
            return false
        }
        return true
    }

    private fun isTemporary(msg: String?) = msg != null && (
            msg.contains("temporary", true) || msg.contains("timeout", true) || msg.contains("timed out", true))

    private fun backoff(reason: String, attempt: Int): Long {
        if (reason == "client_timeout" || reason == "server_timeout") return 0
        val exp = minOf(MAX_BACKOFF_MS, BASE_BACKOFF_MS * (1L shl (attempt - 1)))
        return exp / 2 + ThreadLocalRandom.current().nextLong(exp / 2 + 1)
    }

    private fun parseRetryAfter(header: String?): Long? {
        val v = header?.trim()?.toLongOrNull() ?: return null
        return if (v > 1_000_000_000_000L) maxOf(0, v - now()) else TimeUnit.SECONDS.toMillis(v.coerceAtLeast(0))
    }

    private fun outcomeTag(r: AttemptResult) = when (r) {
        is AttemptResult.Success -> "success"
        is AttemptResult.Retryable -> r.reason
        is AttemptResult.Fatal -> "fatal"
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
