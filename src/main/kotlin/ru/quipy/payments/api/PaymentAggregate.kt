package ru.quipy.payments.api

import ru.quipy.core.annotations.AggregateType
import ru.quipy.domain.Aggregate

const val AGGREGATE_PAYMENT_EVENTS_TABLE = "aggregate-payment"

@AggregateType(aggregateEventsTableName = AGGREGATE_PAYMENT_EVENTS_TABLE)
class PaymentAggregate : Aggregate