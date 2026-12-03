package ru.quipy.apigateway

import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.common.utils.TokenBucketRateLimiter

import ru.quipy.orders.repository.OrderRepository
import ru.quipy.payments.logic.OrderPayer
import ru.quipy.payments.logic.PaymentMetrics
import java.time.Duration
import java.util.*
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit

@RestController
class APIController {

    val logger: Logger = LoggerFactory.getLogger(APIController::class.java)

    @Autowired
    private lateinit var orderRepository: OrderRepository

    @Autowired
    private lateinit var orderPayer: OrderPayer

    @Autowired
    private lateinit var paymentMetrics: PaymentMetrics

    @PostMapping("/users")
    fun createUser(@RequestBody req: CreateUserRequest): User {
        return User(UUID.randomUUID(), req.name)
    }

    data class CreateUserRequest(val name: String, val password: String)

    data class User(val id: UUID, val name: String)

    @PostMapping("/orders")
    fun createOrder(@RequestParam userId: UUID, @RequestParam price: Int): Order {
        val order = Order(
            UUID.randomUUID(),
            userId,
            System.currentTimeMillis(),
            OrderStatus.COLLECTING,
            price,
        )
        return orderRepository.save(order)
    }

    data class Order(
        val id: UUID,
        val userId: UUID,
        val timeCreated: Long,
        val status: OrderStatus,
        val price: Int,
    )

    enum class OrderStatus {
        COLLECTING,
        PAYMENT_IN_PROGRESS,
        PAID,
    }

    @PostMapping("/orders/{orderId}/payment")
    fun payOrder(@PathVariable orderId: UUID, @RequestParam deadline: Long): ResponseEntity<PaymentSubmissionDto> {

        if (!inputRateLimiter.tick()) {
            paymentMetrics.rejected()

            val retryAt = System.currentTimeMillis() + 1000
            logger.warn("Rejecting payment for order $orderId: input rate limit, retry after $retryAt")

            return ResponseEntity
                .status(HttpStatus.TOO_MANY_REQUESTS)
                .header("Retry-After", retryAt.toString())
                .build()
        }

        paymentMetrics.submitted()

        val paymentId = UUID.randomUUID()
        val order = orderRepository.findById(orderId)?.let {
            orderRepository.save(it.copy(status = OrderStatus.PAYMENT_IN_PROGRESS))
            it
        } ?: throw IllegalArgumentException("No such order $orderId")

        //val createdAt = orderPayer.processPayment(orderId, order.price, paymentId, deadline)
        //return ResponseEntity.ok(PaymentSubmissionDto(createdAt, paymentId))
        return try {
            val createdAt = orderPayer.processPayment(orderId, order.price, paymentId, deadline)
            ResponseEntity.ok(PaymentSubmissionDto(createdAt, paymentId))
        } catch (e: RejectedExecutionException) {
            paymentMetrics.rejected()
            val retryAt = System.currentTimeMillis() + 2000
            ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                .header("Retry-After", retryAt.toString())
                .build()
        }
    }

    class PaymentSubmissionDto(
        val timestamp: Long,
        val transactionId: UUID
    )
}

/*
// тест #1
private val inputRateLimiter = SlidingWindowRateLimiter(
    rate = 11,
    window = Duration.ofSeconds(1),
)
*/

// тест #2 / #3
private val inputRateLimiter = TokenBucketRateLimiter(
    rate = 100,
    bucketMaxCapacity = 150,
    window = 1,
    timeUnit = TimeUnit.SECONDS
)
