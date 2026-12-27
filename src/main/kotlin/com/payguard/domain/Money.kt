package com.payguard.domain

import java.math.BigInteger

/** An ISO-4217 code shape, compiled once rather than per request. */
val CURRENCY_CODE = Regex("[A-Z]{3}")

/** Minor units only. A currency is explicit even when all local fixtures use SGD. */
data class MoneyMinor(val minor: Long, val currency: String) {
    init {
        require(currency.matches(CURRENCY_CODE)) { "ISO-4217 currency code required" }
    }

    fun requirePositive(): MoneyMinor {
        require(minor > 0) { "amount must be positive" }
        return this
    }
}

/** Exact rational fixed rate; round half to even in target minor units. */
data class FxRate(val numerator: Long, val denominator: Long) {
    init {
        require(numerator > 0 && denominator > 0)
    }

    fun convert(amount: MoneyMinor, target: String): MoneyMinor {
        amount.requirePositive()
        return MoneyMinor(divideHalfEven(amount.minor, numerator, denominator), target).requirePositive()
    }
}

/**
 * The part of [total] that [part] out of [whole] carries, rounded half to even. Applied to running
 * totals, the shares of successive partial operations add up to exactly [total].
 */
fun prorateHalfEven(total: Long, part: Long, whole: Long): Long {
    require(total >= 0 && part in 0..whole && whole > 0)
    return divideHalfEven(total, part, whole)
}

private fun divideHalfEven(value: Long, multiplier: Long, divisor: Long): Long {
    val product = BigInteger.valueOf(value).multiply(BigInteger.valueOf(multiplier))
    val bigDivisor = BigInteger.valueOf(divisor)
    val quotient = product.divide(bigDivisor)
    val doubled = product.remainder(bigDivisor).multiply(BigInteger.TWO)
    val rounded = if (doubled > bigDivisor || (doubled == bigDivisor && quotient.testBit(0))) {
        quotient + BigInteger.ONE
    } else quotient
    return rounded.longValueExact()
}
