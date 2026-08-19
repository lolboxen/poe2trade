package poe.remote

import org.apache.pekko.Done
import org.apache.pekko.http.scaladsl.model.*
import org.apache.pekko.stream.scaladsl.Source
import com.typesafe.config.Config
import play.api.libs.json.*
import play.api.libs.json.JsonNaming.SnakeCase
import poe.remote.MetalTrade.*

import java.time.Duration
import scala.concurrent.{ExecutionContext, Future}

trait MetalTrade {
  def search(query: String)(using league: League)(using ExecutionContext): Future[Response[SearchResponse]]

  def fetch(slug: String)(using ExecutionContext): Future[Response[FetchResponse]]

  def travel(token: String)(using ExecutionContext): Future[Response[WhisperResult]]

  def subscribe(id: String)(using league: League)(using ExecutionContext): Source[ItemListed, Future[Done]]
}

object MetalTrade {
  case class Authorization(session: String)

  object Authorization {
    def fromConfig(config: Config): Authorization = {
      val session = config.getString("session")
      Authorization(session)
    }
  }

  case class League(name: String)

  case class SearchResponse(id: String, complexity: Int, inexact: Boolean = false, result: List[String], total: Int)
  object SearchResponse:
    given Format[SearchResponse] = Json.using[Json.WithDefaultValues].format[SearchResponse]

  enum Currency:
    case OrbOfAugmentation
    case OrbOfTransmutation
    case RegalOrb
    case OrbOfAlchemy
    case VaalOrb
    case ExaltedOrb
    case DivineOrb
    case ChaosOrb
    case OrbOfAnnulment
    case MirrorOfKalandra
    case Unknown(name: String)
  object Currency {

    private val nameToType = Map(
      "aug" -> OrbOfAugmentation,
      "transmute" -> OrbOfTransmutation,
      "regal" -> RegalOrb,
      "alchemy" -> OrbOfAlchemy,
      "vaal" -> VaalOrb,
      "exalted" -> ExaltedOrb,
      "divine" -> DivineOrb,
      "chaos" -> ChaosOrb,
      "annulment" -> OrbOfAnnulment,
      "mirror" -> MirrorOfKalandra
    )

    private val typeToName = nameToType.map(_.swap)

    def apply(name: String): Currency = nameToType.getOrElse(name, Unknown(name))

    extension (currency: Currency)
      private def name: String = currency match {
        case Unknown(name) => name
        case currency      => typeToName(currency)
      }

    given Reads[Currency] = Reads {
      case JsString(name) => JsSuccess(Currency(name))
      case other          => JsError(s"expected string but got $other")
    }

    given Writes[Currency] = Writes(x => JsString(x.name))
  }

  case class ItemListed(result: String, count: Int)
  object ItemListed:
    given Format[ItemListed] = Json.format[ItemListed]

  case class StashLocation(name: String, x: Int, y: Int)
  object StashLocation:
    given Format[StashLocation] = Json.format[StashLocation]

  case class Price(`type`: String, amount: Int, currency: Currency)
  object Price:
    given Format[Price] = Json.format[Price]

  case class Account(name: String)
  object Account:
    given Format[Account] = Json.format[Account]

  case class ItemHeader(method: String,
                        indexed: String,
                        stash: StashLocation,
                        price: Price,
                        fee: Int,
                        account: Account,
                        hideoutToken: Option[String])
  object ItemHeader:
    given Format[ItemHeader] = Json.configured(using JsonConfiguration(SnakeCase)).format[ItemHeader]

  case class ItemProperty(name: String, values: List[JsValue], displayMode: Int, `type`: Option[Int])
  object ItemProperty:
    given Format[ItemProperty] = Json.format[ItemProperty]

  case class Item(realm: String,
                  verified: Boolean = false,
                  w: Int,
                  h: Int,
                  icon: String,
                  league: String,
                  id: String,
                  name: String,
                  typeLine: String,
                  baseType: String,
                  rarity: String = "Normal",
                  ilvl: Int,
                  identified: Boolean = false,
                  note: String,
                  corrupted: Boolean = false,
                  properties: List[ItemProperty],
                  descrText: Option[String],
                  frameType: Int,
                  frameTypeId: String)
  object Item:
    given Format[Item] = Json.using[Json.WithDefaultValues].format[Item]

  case class ItemEnvelope(id: String, listing: ItemHeader, item: Item)
  object ItemEnvelope:
    given Format[ItemEnvelope] = Json.format[ItemEnvelope]

  case class FetchResponse(result: List[ItemEnvelope])
  object FetchResponse:
    given Format[FetchResponse] = Json.format[FetchResponse]

  case class WhisperResponse(success: Boolean)
  object WhisperResponse:
    given Format[WhisperResponse] = Json.format[WhisperResponse]

  case class ErrorResult(code: Int, message: String)
  object ErrorResult:
    given Format[ErrorResult] = Json.format[ErrorResult]

  enum Err:
    case NotFound
    case RateLimited(duration: Duration)
    case Unknown(code: Int, message: String)
  object Err {
    def fromResult(result: ErrorResult, rateLimit: RateLimit.Context): Err =
      result.code match
        case 1 => Err.NotFound
        case 3 => Err.RateLimited(rateLimit.retryAfter)
        case _ => Err.Unknown(result.code, result.message)
  }
  
  case class Response[T](rateLimit: RateLimit.Context, data: Either[Err, T])

  case class WhisperResult(contested: Boolean, err: Option[Err]) {
    def isSuccess: Boolean = !contested && err.isEmpty
  }

  object RateLimit {
    case class Context(policy: String, limits: Map[String, PolicyLimit], retryAfter: Duration)
    case class PolicyLimit(name: String, rules: List[Triple], state: List[Triple])
    type Hits = Int
    type Period = Duration
    type EnforcePeriod = Duration
    type Triple = (Hits, Period, EnforcePeriod)

    def parse(resp: HttpResponse): Option[Context] =
      resp.header("X-Rate-Limit-Policy").map(_.value).map { policy =>
        val ruleNames = resp.header("X-Rate-Limit-Rules").map(_.value.split(",").toList).getOrElse(Nil)
        val retryAfter = Duration.ofSeconds(resp.header("Retry-After").map(_.value).getOrElse("0").toInt)

        val policyMap = ruleNames
          .map { name =>
            for {
              ruleText  <- Right(resp.header(s"X-Rate-Limit-$name").get.value)
              stateText <- Right(resp.header(s"X-Rate-Limit-$name-State").get.value)
              rules     <- parseTriples(ruleText)
              state     <- parseTriples(stateText)
            } yield name -> PolicyLimit(name, rules, state)
          }
          .map(_.toOption.get)
          .toMap

        Context(policy, policyMap, retryAfter)
      }

    def parseTriples(value: String): Either[Throwable, List[Triple]] =
      value.split(",").map(parseTriple)
        .foldLeft(Right(Nil): Either[Throwable, List[Triple]]) {
          case Left(x)    -> _        => Left(x)
          case _          -> Left(x)  => Left(x)
          case Right(x)   -> Right(y) => Right(x :+ y)
        }

    def parseTriple(value: String): Either[Throwable, Triple] =
      value.split(":").toList match
        case List(a, b, c) =>
          for {
            a <- a.toIntOption.toRight(new Throwable(s"Invalid count: $a"))
            b <- b.toIntOption.toRight(new Throwable(s"Invalid duration: $b"))
            c <- c.toIntOption.toRight(new Throwable(s"Invalid count: $c"))
          } yield (a, Duration.ofSeconds(b), Duration.ofSeconds(c))
        case _ => Left(new Throwable(s"Invalid triple: $value"))
  }

  object Uris {
    val base = Uri("https://www.pathofexile.com/api/trade2")
    val wss  = Uri("wss://www.pathofexile.com/api/trade2/live/poe2")
    val search = Uri.Path("search")
    val fetch = Uri.Path("fetch")
    val whisper = Uri.Path("whisper")
  }
}
