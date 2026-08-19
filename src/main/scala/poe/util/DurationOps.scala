package poe.util

import java.time.Duration
import scala.concurrent.duration.{Duration => ScalaDuration}

object DurationOps:
  extension (left: Duration)
    infix def min(right: Duration): Duration = if (left.compareTo(right) < 0) left else right
    infix def max(right: Duration): Duration = if (left.compareTo(right) > 0) left else right
    def +(right: Duration): Duration = left.plus(right)
    def -(right: Duration): Duration = left.minus(right)
    def >(right: Duration): Boolean = left.compareTo(right) > 0
    def >=(right: Duration): Boolean = left.compareTo(right) >= 0
    def <(right: Duration): Boolean = left.compareTo(right) < 0
    def <=(right: Duration): Boolean = left.compareTo(right) <= 0
    def /(amount: Int): Duration = left.dividedBy(amount)
    def toScala: ScalaDuration = ScalaDuration(left.toNanos, scala.concurrent.duration.NANOSECONDS)