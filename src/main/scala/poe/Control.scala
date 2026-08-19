package poe

import org.apache.pekko.Done
import org.apache.pekko.actor.typed.Scheduler
import org.apache.pekko.actor.typed.scaladsl.AskPattern.Askable
import org.apache.pekko.util.Timeout
import poe.QueryRegistry.{UnwatchReply, WatchReply}

import scala.concurrent.duration.DurationInt
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

class Control(val continueGate: ContinueGate,
              val skipGate: SkipGate,
              queryRegistry: QueryRegistry.Ref)
             (using Scheduler, ExecutionContext) {
  
  private given Timeout = 5.minutes
  
  def watch(name: String, query: String): Future[Done] =
    queryRegistry.ask[WatchReply](QueryRegistry.Protocol.Watch(name, query, _))
      .transform {
        case Success(WatchReply.Accepted)    => Success(Done)
        case Success(WatchReply.Duplicate)   => Failure(new Exception(s"Duplicate watch request"))
        case Success(WatchReply.MaxCapacity) => Failure(new Exception(s"Max capacity reached"))
        case Failure(cause)                  => Failure(cause)
      }
  
  def unwatch(name: String): Future[Done] =
    queryRegistry.ask[UnwatchReply](QueryRegistry.Protocol.Unwatch(name, _))
      .transform {
        case Success(UnwatchReply.Done)     => Success(Done)
        case Success(UnwatchReply.NotFound) => Failure(new Exception(s"Watch not found"))
        case Failure(cause)                 => Failure(cause)
      }
}
