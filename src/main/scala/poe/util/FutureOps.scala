package poe.util

import org.apache.pekko.actor.typed.Scheduler

import java.time.Duration
import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{ExecutionContext, Future, Promise}

object FutureOps {
  extension [T](future: Future[T]) {
    def tap(f: T => Unit)(using ExecutionContext): Future[T] = future.map { x => f(x); x }
  }

  def delay(duration: FiniteDuration)(using s: Scheduler)(using ExecutionContext): Future[Unit] = {
    val p = Promise[Unit]()
    s.scheduleOnce(duration, () => p.success(()))
    p.future
  }
  
  def delay(duration: Duration)(using s: Scheduler)(using ExecutionContext): Future[Unit] = {
    val p = Promise[Unit]()
    s.scheduleOnce(duration, () => p.success(()), summon[ExecutionContext])
    p.future
  }
}