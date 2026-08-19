package poe

import scala.concurrent.{Future, Promise}

class ContinueGate {
  private var waiting: Option[Promise[Unit]] = None

  def pause(): Future[Unit] = synchronized {
    if (waiting.nonEmpty)
      throw IllegalStateException("Item processing is already paused")

    val result = Promise[Unit]()
    waiting = Some(result)
    result.future
  }

  def continue(): Boolean = {
    val current = synchronized {
      val result = waiting
      waiting = None
      result
    }

    current.exists(_.trySuccess(()))
  }
}
