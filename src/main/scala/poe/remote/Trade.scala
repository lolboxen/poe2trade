package poe.remote

import org.apache.pekko.Done
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.actor.typed.scaladsl.AskPattern.Askable
import org.apache.pekko.actor.typed.scaladsl.adapter.ClassicActorSystemOps
import org.apache.pekko.actor.typed.{ActorRef, Behavior, Scheduler}
import org.apache.pekko.actor.typed.scaladsl.{ActorContext, Behaviors, StashBuffer}
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.util.Timeout
import com.google.inject.Inject
import poe.remote.Trade.Response
import poe.remote.MetalTrade.Err.RateLimited
import poe.remote.MetalTrade.RateLimit.Triple
import poe.remote.MetalTrade.{Err, FetchResponse, ItemListed, League, RateLimit, SearchResponse, WhisperResult}
import poe.util.DurationOps.*
import poe.util.InstantOps.*

import java.time.{Duration, Instant}
import scala.concurrent.duration.DurationInt
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

class Trade @Inject() (inner: MetalTrade)(using Scheduler, ExecutionContext)(using system: ActorSystem) {
  private type TR[T] = Try[Response[T]]
  private val P = Trade.PolicyRunner.Protocol

  private val search = system.spawn(Trade.PolicyRunner[SearchResponse](), "trade-search")
  private val fetch = system.spawn(Trade.PolicyRunner[FetchResponse](), "trade-fetch")
  private val travel = system.spawn(Trade.PolicyRunner[WhisperResult](), "trade-travel")

  given Timeout = Timeout(1.minute)

  def search(query: String)(using league: League): Future[Response[SearchResponse]] =
    search
      .ask[TR[SearchResponse]](replyTo => P.Dispatch(() => inner.search(query), replyTo))
      .flatMap(Future.fromTry)

  def fetch(slug: String): Future[Response[FetchResponse]] =
    fetch
      .ask[TR[FetchResponse]](replyTo => P.Dispatch(() => inner.fetch(slug), replyTo))
      .flatMap(Future.fromTry)

  def travel(token: String): Future[Response[WhisperResult]] =
    travel
      .ask[TR[WhisperResult]](replyTo => P.Dispatch(() => inner.travel(token), replyTo))
      .flatMap(Future.fromTry)

  def subscribe(id: String)(using league: League): Source[ItemListed, Future[Done]] =
    inner.subscribe(id)
}

object Trade {

  type Response[T] = Either[Err, T]

  object Policies {
    val search = "trade-search-request-limit"
    val fetch = "trade-fetch-request-limit"
    val travel = "trade-whisper-request-limit"
  }

  case class History(times: Vector[Instant]) {
    def log(time: Instant): History = History(times :+ time)
    def compact(cutoff: Instant): History = History(times.filter(_.isAfter(cutoff)))
    def compact(last: Duration, now: Instant): History = compact(now.minus(last))
    def hitsSince(cutoff: Instant): Int = times.count(x => x.compareTo(cutoff) >= 0)
    def hitsSince(last: Duration, now: Instant): Int = hitsSince(now.minus(last))
    def select(last: Duration, now: Instant): List[Instant] = times.takeRight(hitsSince(last, now)).toList
  }

  object History {
    val empty = History(Vector.empty)
  }

  case class Policy(buckets: List[Bucket], history: History, waitUntil: Instant, lastAttempt: Instant) {
    private val maxPeriod = buckets.map(_.policy.period).maxOption.getOrElse(Duration.ZERO)

    def attempt(now: Instant): Policy.Attempt = {
      val compactedHistory = history.compact(maxPeriod, now)

      val waitFor =
        buckets
          .flatMap { bucket =>
            val relevant = compactedHistory.select(bucket.policy.period, now)
            val historyHits = relevant.size

            if (historyHits >= bucket.policy.maxHits) {
              val sinceOldest = now - relevant.head
              val soonest = bucket.policy.period - sinceOldest max Duration.ZERO
              Some(soonest + Duration.ofSeconds(1))
            }
            // externally we reached cap, wait at least half the policy period
            else if (bucket.hits >= bucket.policy.maxHits) {
              val sinceWitnessed = now - bucket.timestamp
              val halfPolicy = bucket.policy.period / 2
              if sinceWitnessed >= halfPolicy then None
              else Some(halfPolicy - sinceWitnessed)
            }
            else None
          }
          .maxOption
          .getOrElse(Duration.ZERO)
          .max(waitUntil - now max Duration.ZERO)

      if (waitFor.isZero) Policy.Attempt.Success(copy(history = compactedHistory.log(now), lastAttempt = now))
      else Policy.Attempt.Wait(waitFor, copy(history = compactedHistory, lastAttempt = now))
    }

    def update(around: Instant, rateLimit: RateLimit.Context): Policy = {
      val nextWaitUntil =
        if rateLimit.retryAfter.isZero then waitUntil
        else around + rateLimit.retryAfter

      val buckets = rateLimit.limits.values.toList.flatMap { policyLimit =>
        policyLimit.rules.zip(policyLimit.state).map(Bucket.init(policyLimit.name, around, _, _))
      }

      copy(buckets = buckets, waitUntil = nextWaitUntil)
    }
  }

  object Policy {
    val empty = Policy(List.empty, History.empty, Instant.EPOCH, Instant.EPOCH)

    enum Attempt:
      case Success(policy: Policy)
      case Wait(dur: Duration, policy: Policy)
  }

  case class Rule(maxHits: Int, period: Duration, penalty: Duration)

  case class Bucket(name: String, policy: Rule, hits: Int, timestamp: Instant)

  object Bucket {
    def init(name: String, around: Instant, ruleT: Triple, stateT: Triple): Bucket = {
      assert(ruleT._2 == stateT._2, "triples are not related because period does not match")
      val rule = Rule.apply.tupled(ruleT)
      val (hits, _, _) = stateT
      Bucket(name, rule, hits, around)
    }
  }

  private object PolicyRunner {
    private type B[T] = Behavior[Protocol[T]]

    enum Protocol[T]:
      case Dispatch(f: () => Future[MetalTrade.Response[T]], replyTo: ActorRef[Try[Trade.Response[T]]])
      private[PolicyRunner] case Response(value: Try[MetalTrade.Response[T]], replyTo: ActorRef[Try[Trade.Response[T]]])

    private enum DispatchResult:
      case RateLimited
      case Dispatched(policy: Policy)

    def apply[T](): Behavior[Protocol[T]] =
      Behaviors.setup { ctx =>
        Behaviors.withStash(1024) { stash =>
          new PolicyRunner[T](ctx, stash).idle(Policy.empty)
        }
      }
  }

  private class PolicyRunner[T](ctx: ActorContext[PolicyRunner.Protocol[T]], stash: StashBuffer[PolicyRunner.Protocol[T]]) {
    import PolicyRunner.*
    
    def init(policy: Policy): Behavior[Protocol[T]] = idle(policy)

    private def idle(policy: Policy): B[T] =
      Behaviors.receiveMessagePartial {
        case msg @Protocol.Dispatch(_, _) =>
          routeDispatch(msg, policy) match {
            case DispatchResult.RateLimited => Behaviors.same
            case DispatchResult.Dispatched(nextPolicy) => awaitingReply(nextPolicy)
          }
      }

    private def awaitingReply(policy: Policy): B[T] =
      Behaviors.receiveMessage {
        case msg @ Protocol.Dispatch(_, _) =>
          stash.stash(msg)
          Behaviors.same
        case msg @ Protocol.Response(_, _) =>
          val nextPolicy = handleResponse(msg, policy)
          stash.unstash(idle(nextPolicy), 1, identity)
      }

    private def routeDispatch(msg: Protocol.Dispatch[T],
                              policy: Policy): DispatchResult = {
      given ExecutionContext = ctx.executionContext
      val now = Instant.now()
      policy.attempt(now) match {
        case Policy.Attempt.Success(nextPolicy) =>
          msg.f().onComplete(x => ctx.self ! Protocol.Response(x, msg.replyTo))
          DispatchResult.Dispatched(nextPolicy)
        case Policy.Attempt.Wait(waitFor, _) =>
          msg.replyTo ! Success(Left(RateLimited(waitFor)))
          DispatchResult.RateLimited
      }
    }

    private def handleResponse(msg: Protocol.Response[T], policy: Policy) : Policy =
      msg.value match {
        case Failure(cause) =>
          msg.replyTo ! Failure(cause)
          policy
        case Success(value) =>
          msg.replyTo ! Success(value.data)
          policy.update(Instant.now(), value.rateLimit)
      }
  }
}
