package poe.util

import java.time.{Duration, Instant}
import scala.annotation.targetName
import scala.concurrent.duration.FiniteDuration

object InstantOps:
  extension (left: Instant)
    @targetName("minus")
    def -(right: Instant): Duration = Duration.between(right, left)

    @targetName("minus")
    def -(right: Duration): Instant = left.minus(right)

    @targetName("plus")
    def +(right: Duration): Instant = left.plus(right)

    @targetName("minus")
    inline def -(right: FiniteDuration): Instant = left.minusNanos(right.toNanos)

    @targetName("plus")
    inline def +(right: FiniteDuration): Instant = left.plusNanos(right.toNanos)

    @targetName("lteq")
    def <=(right: Instant): Boolean = left == right || left.isBefore(right)

    @targetName("gt")
    inline def >(right: Instant): Boolean = left.isAfter(right)

    @targetName("lt")
    inline def <(right: Instant): Boolean = left.isBefore(right)

    inline def min(right: Instant): Instant = if left < right then left else right

    inline def max(right: Instant): Instant = if left > right then left else right
