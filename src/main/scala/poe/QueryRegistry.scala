package poe

import org.apache.pekko.{Done, NotUsed}
import org.apache.pekko.actor.typed.{ActorRef, Behavior, PostStop, PreRestart}
import org.apache.pekko.actor.typed.scaladsl.{ActorContext, Behaviors, TimerScheduler}
import org.apache.pekko.http.scaladsl.model.ws.PeerClosedConnectionException
import org.apache.pekko.stream.scaladsl.{Keep, RestartSource, Sink, Source}
import org.apache.pekko.stream.{KillSwitches, Materializer, RestartSettings, SharedKillSwitch}
import org.slf4j.LoggerFactory
import poe.QueryRegistry.*
import poe.remote.MetalTrade.{Err, League}
import poe.remote.{MetalTrade, Trade}
import poe.util.DurationOps.toScala

import java.util.UUID
import scala.collection.immutable
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

object QueryRegistry {
  type Ref = ActorRef[Protocol]
  
  private type B = Behavior[Protocol]

  enum Protocol:
    case Watch(name: String, query: String, replyTo: ActorRef[WatchReply])
    case Unwatch(name: String, replyTo: ActorRef[UnwatchReply])
    case Subscribe(subscriber: ActorRef[Event])
    case Unsubscribe(subscriber: ActorRef[Event])
    private[QueryRegistry] case WatchResult(descriptor: UniqueDescriptor, result: Try[Either[FiniteDuration, Entry.Active]])
    private[QueryRegistry] case FinishedWaiting
    private[QueryRegistry] case WatcherTerminated(descriptor: UniqueDescriptor, result: Try[Done])
    private[QueryRegistry] case SubscriberTerminated(subscriber: ActorRef[Event])

  enum WatchReply:
    case Accepted
    case Duplicate
    case MaxCapacity

  enum UnwatchReply:
    case Done
    case NotFound

  enum Event:
    case Snapshot(watches: Vector[(Descriptor, WatchState)])
    case Starting(descriptor: Descriptor)
    case Connected(descriptor: Descriptor)
    case Failed(descriptor: Descriptor, cause: Throwable)
    case Stopped(descriptor: Descriptor)
    case Bye

  enum WatchState:
    case Starting
    case Connected

  private enum Entry:
    case Pending(descriptor: UniqueDescriptor, killSwitch: SharedKillSwitch)
    case Active(descriptor: UniqueDescriptor, killSwitch: SharedKillSwitch, completion: Future[Done])

  case class Descriptor(name: String, query: String)

  private case class UniqueDescriptor(id: UUID, name: String, query: String)

  private object Entry {
    extension (entry: Entry) {
      def descriptor: UniqueDescriptor =
        entry match {
          case x: Pending => x.descriptor
          case x: Active  => x.descriptor
        }

      def killSwitch: SharedKillSwitch =
        entry match {
          case x: Pending => x.killSwitch
          case x: Active  => x.killSwitch
        }
    }
  }

  private enum Mode:
    case Active
    case RateLimited(retry: immutable.Queue[Entry.Pending])

  private case class State(registry: Map[String, Entry], subscriptions: Set[ActorRef[Event]], mode: Mode)

  private val log = LoggerFactory.getLogger(getClass)

  def apply(trade: Trade, monitorInput: Sink[MetalTrade.ItemListed, NotUsed])
           (using League, ExecutionContext, Materializer): B =
    Behaviors.setup { ctx =>
      Behaviors.withTimers { scheduler =>
        new QueryRegistry(trade, monitorInput, ctx, scheduler).init()
      }
    }
}

class QueryRegistry private (trade: Trade,
                             monitorInput: Sink[MetalTrade.ItemListed, NotUsed],
                             ctx: ActorContext[Protocol],
                             scheduler: TimerScheduler[Protocol])
                            (using League, ExecutionContext, Materializer) {
  def init(): B = behavior(State(Map.empty, Set.empty, Mode.Active))

  private def behavior(state: State): B =
    Behaviors
      .receiveMessage[Protocol] {
        case msg: Protocol.Watch                => onWatch(state, msg)
        case msg: Protocol.Unwatch              => onUnwatch(state, msg)
        case msg: Protocol.Subscribe            => onSubscribe(state, msg)
        case msg: Protocol.Unsubscribe          => onUnsubscribe(state, msg)
        case msg: Protocol.WatchResult          => onWatchResult(state, msg)
        case Protocol.FinishedWaiting           => onFinishedWaiting(state)
        case msg: Protocol.WatcherTerminated    => onWatcherTerminated(state, msg)
        case msg: Protocol.SubscriberTerminated => onSubscriberTerminated(state, msg)
      }
      .receiveSignal {
        case (_, PostStop | PreRestart) => cleanup(state)
      }

  private def onWatch(state: State, message: Protocol.Watch): B = {
    import message.*
    if (exists(state, name, query)) {
      replyTo ! WatchReply.Duplicate
      Behaviors.same
    }
    else if (state.registry.size >= 20) {
      replyTo ! WatchReply.MaxCapacity
      Behaviors.same
    }
    else {
      replyTo ! WatchReply.Accepted
      broadcast(state, Event.Starting(Descriptor(name, query)))

      val descriptor = UniqueDescriptor(UUID.randomUUID(), name, query)
      val pending: Entry.Pending = Entry.Pending(descriptor, KillSwitches.shared(s"watch-${descriptor.id.toString}"))
      val nextRegistry = state.registry.updated(name, pending)

      state.mode match {
        case Mode.Active =>
          dispatch(descriptor, pending.killSwitch)
          behavior(state.copy(registry = nextRegistry))

        case Mode.RateLimited(retry) =>
          behavior(state.copy(registry = nextRegistry, mode = Mode.RateLimited(retry.enqueue(pending))))
      }
    }
  }

  private def onUnwatch(state: State, message: Protocol.Unwatch): B = {
    import message.*
    if (!state.registry.contains(name)) {
      replyTo ! UnwatchReply.NotFound
      Behaviors.same
    }
    else {
      val entry = state.registry(name)

      replyTo ! UnwatchReply.Done
      broadcast(state, Event.Stopped(Descriptor(entry.descriptor.name, entry.descriptor.query)))

      entry match {
        case x: Entry.Pending => x.killSwitch.shutdown()
        case x: Entry.Active  => x.killSwitch.shutdown()
      }

      val nextRegistry = state.registry - name

      state.mode match {
        case Mode.Active =>
          behavior(state.copy(registry = nextRegistry))

        case Mode.RateLimited(retry) =>
          val nextRetry = retry.filterNot(_.descriptor.name == name)
          behavior(state.copy(registry = nextRegistry, mode = Mode.RateLimited(nextRetry)))
      }
    }
  }

  private def onWatchResult(state: State, message: Protocol.WatchResult): B = {
    import message.*
    state.registry.get(descriptor.name) match {
      case None                                     => discard(result)
      // this would be unexpected, it should be None or Entry.Pending
      case Some(_: Entry.Active)                    => discard(result)
      // A stale successful registration created a stream, so close it.
      case Some(_) if !isCurrent(state, descriptor) => discard(result)
      case Some(pending: Entry.Pending)             =>
        result match {
          case Success(Right(entry)) =>
            log.info("subscribed to {}", descriptor.name)
            broadcast(state, Event.Connected(Descriptor(descriptor.name, descriptor.query)))
            entry.completion.onComplete(x => ctx.self ! Protocol.WatcherTerminated(descriptor, x))
            behavior(state.copy(registry = state.registry + (descriptor.name -> entry)))

          case Success(Left(waitUntil)) =>
            state.mode match {
              case Mode.Active =>
                scheduler.startSingleTimer(Protocol.FinishedWaiting, waitUntil)
                behavior(state.copy(mode = Mode.RateLimited(immutable.Queue(pending))))

              case Mode.RateLimited(queue) =>
                behavior(state.copy(mode = Mode.RateLimited(queue :+ pending)))
            }

          case Failure(cause) =>
            broadcast(state, Event.Failed(Descriptor(descriptor.name, descriptor.query), cause))
            log.error(s"Failed to watch query ${descriptor.name}", cause)
            behavior(state.copy(registry = state.registry - descriptor.name))
        }
    }
  }

  private def onWatcherTerminated(state: State, message: Protocol.WatcherTerminated): B = {
    import message.*
    if (isCurrent(state, descriptor)) {
      val basicDescriptor = Descriptor(descriptor.name, descriptor.query)
      message.result match {
        case Success(_)     => broadcast(state, Event.Stopped(basicDescriptor))
        case Failure(cause) => broadcast(state, Event.Failed(basicDescriptor, cause))
      }
      result.failed.foreach { cause => log.error(s"Watcher ${descriptor.name} failed", cause)}
      behavior(state.copy(registry = state.registry.removed(descriptor.name)))
    }
    else Behaviors.same
  }

  private def onFinishedWaiting(state: State): B =
    state.mode match {
      case Mode.Active => Behaviors.same
      case Mode.RateLimited(queue) =>
        dispatchAll(queue)
        behavior(state.copy(mode = Mode.Active))
    }
    
  private def onSubscribe(state: State, message: Protocol.Subscribe): B = {
    val descriptors =
      state.registry.values.map {
        case x: Entry.Pending => (Descriptor(x.descriptor.name, x.descriptor.query), WatchState.Starting)
        case x: Entry.Active  => (Descriptor(x.descriptor.name, x.descriptor.query), WatchState.Connected)
      }
    ctx.watchWith(message.subscriber, Protocol.SubscriberTerminated(message.subscriber))
    message.subscriber ! Event.Snapshot(descriptors.toVector)
    behavior(state.copy(subscriptions = state.subscriptions + message.subscriber))
  }

  private def onUnsubscribe(state: State, message: Protocol.Unsubscribe): B = {
    ctx.unwatch(message.subscriber)
    message.subscriber ! Event.Bye
    behavior(state.copy(subscriptions = state.subscriptions - message.subscriber))
  }

  private def onSubscriberTerminated(state: State, message: Protocol.SubscriberTerminated): B =
    behavior(state.copy(subscriptions = state.subscriptions - message.subscriber))

  private def broadcast(state: State, event: Event): Unit =
    state.subscriptions.foreach(_ ! event)

  private def isCurrent(state: State, descriptor: UniqueDescriptor): Boolean =
    state.registry
      .get(descriptor.name)
      .exists(_.descriptor == descriptor)

  private def discard(result: Try[Either[FiniteDuration, Entry.Active]]): B = {
    result.toOption
      .flatMap(_.toOption)
      .foreach(_.killSwitch.shutdown())
    Behaviors.same
  }

  private def exists(state: State, name: String, query: String): Boolean =
    state.registry.contains(name) || state.registry.values.exists(_.descriptor.query == query)

  private def dispatch(descriptor: UniqueDescriptor, killSwitch: SharedKillSwitch): Unit =
    ctx.pipeToSelf(register(descriptor, killSwitch))(Protocol.WatchResult(descriptor, _))

  private def dispatchAll(queue: immutable.Queue[Entry.Pending]): Unit =
    queue.foreach(x => dispatch(x.descriptor, x.killSwitch))

  private def register(descriptor: UniqueDescriptor, killSwitch: SharedKillSwitch): Future[Either[FiniteDuration, Entry.Active]] =
    start(descriptor.query).flatMap {
      case Left(Err.RateLimited(waitFor)) =>
        waitFor.toScala match {
          case x: FiniteDuration => Future.successful(Left(x))
          case _ => Future.failed(Exception("Rate limit duration is infinite"))
        }
      case Left(err) => Future.failed(Exception(s"subscribe to ${descriptor.query} failed: $err"))
      case Right(source) =>
        val completion =
          source
            .via(killSwitch.flow)
            .watchTermination(Keep.right)
            // if the stream fails even with restarting
            // then recover with empty source to get us removed from monitorInput
            .recoverWith(_ => Source.empty)
            .toMat(monitorInput)(Keep.left)
            .run()
        Future.successful(Right(Entry.Active(descriptor, killSwitch, completion)))
    }

  private def start(query: String): Future[Either[MetalTrade.Err, Source[MetalTrade.ItemListed, NotUsed]]] = {
    val restartSettings =
      RestartSettings(2.seconds, 30.seconds, 0.2).withRestartOn {
        case x: PeerClosedConnectionException if x.closeCode == 1002 && x.closeReason.contains("1013") =>
          log.error("web socket closed with rate limit code, will not retry")
          false
        case x: IllegalArgumentException =>
          log.error("web socket closed with illegal argument exception, will not retry", x)
          false
        case _ => true
      }

    trade.search(query).map {
      case Left(err) => Left(err)
      case Right(search) => Right(RestartSource.withBackoff(restartSettings)(() => trade.subscribe(search.id)))
    }
  }

  private def cleanup(state: State): B = {
    state.registry.values.foreach { entry =>
      entry.killSwitch.shutdown()
      broadcast(state, Event.Stopped(Descriptor(entry.descriptor.name, entry.descriptor.query)))
    }
    state.subscriptions.foreach(ctx.unwatch)
    broadcast(state, Event.Bye)
    Behaviors.same
  }
}
