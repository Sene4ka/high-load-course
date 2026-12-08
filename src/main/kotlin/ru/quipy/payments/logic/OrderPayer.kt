package ru.quipy.payments.logic

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PostConstruct
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import ru.quipy.common.utils.CallerBlockingRejectedExecutionHandler
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

@Service
class OrderPayer {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    @Autowired
    private lateinit var paymentMetrics: PaymentMetrics

    @Autowired
    private lateinit var meterRegistry: MeterRegistry

    @PostConstruct
    fun registerMetrics() {
        Gauge.builder("payment_executor_queue_size") {
            paymentExecutor.queue.size.toDouble()
        }.register(meterRegistry)
    }

    private val paymentExecutor = ThreadPoolExecutor(
        200,
        200,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(2048),
        NamedThreadFactory("payment-submission-executor"),
        ThreadPoolExecutor.AbortPolicy() //CallerBlockingRejectedExecutionHandler()
    )

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()
        val enqueuedAtNanos = System.nanoTime()
        paymentExecutor.submit {
            try {
                paymentMetrics.recordQueueWait(enqueuedAtNanos)
                paymentMetrics.timeAggregateCreate {
                    paymentESService.create {
                        it.create(paymentId, orderId, amount)
                    }
                }
            } catch (e: Exception) {
                logger.error("Payment $paymentId create failed", e)
                return@submit
            }

            try {
                paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
            } catch (e: Exception) {
                logger.error("Payment $paymentId submit failed", e)
                try {
                    paymentESService.update(paymentId) {
                        it.logProcessing(false, now(), UUID.randomUUID(), reason = "submit_failed")
                    }
                } catch (e2: Exception) {
                    logger.error("Could not log failure for $paymentId", e2)
                }
            }
        }
        return createdAt
    }
}