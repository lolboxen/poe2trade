package poe.remote

import org.apache.pekko.Done
import org.apache.pekko.http.scaladsl.HttpExt
import org.apache.pekko.http.scaladsl.client.RequestBuilding.{Get, Post}
import org.apache.pekko.http.scaladsl.model.{HttpRequest, StatusCodes, Uri}
import org.apache.pekko.http.scaladsl.model.headers.{Cookie, HttpOrigin, Origin, RawHeader, `User-Agent`}
import org.apache.pekko.http.scaladsl.model.ws.{Message, TextMessage, WebSocketRequest}
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.{Flow, Keep, Source}
import com.google.inject.Inject
import org.slf4j.LoggerFactory
import poe.extensions.HttpExtOps.readJsonWithResponse
import poe.json.PlayPekkoSupport.given
import play.api.libs.json.{JsValue, Json, Reads}
import poe.remote.MetalTrade.*

import scala.concurrent.{ExecutionContext, Future}

class PekkoHttpTrade @Inject()(auth: Authorization, http: HttpExt)(using Materializer) extends MetalTrade {

  private val log = LoggerFactory.getLogger(this.getClass)

  private val headers = List(
    Cookie("POESESSID", auth.session),
    Origin(HttpOrigin("https://www.pathofexile.com")),
    `User-Agent`("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36"),
    RawHeader("X-Requested-With", "XMLHttpRequest")
  )

  def search(query: String)(using league: League)(using ExecutionContext): Future[Response[SearchResponse]] = {
    val data = Json.parse(query)
    val uri = p(Uris.search / league.name)
    val req = Post(uri, data).withHeaders(headers)
    readResponse[SearchResponse](req)
  }

  def fetch(slug: String)(using ExecutionContext): Future[Response[FetchResponse]] = {
    val uri = p(Uris.fetch / slug)
    val req = Get(uri).withHeaders(headers)
    readResponse[FetchResponse](req)
  }

  def travel(token: String)(using ExecutionContext): Future[Response[WhisperResult]] = {
    val data = Json.obj("token" -> token)
    val uri = p(Uris.whisper)
    val req = Post(uri, data).withHeaders(headers)
    readResponse[WhisperResponse](req).map {
      case Response(context, Right(WhisperResponse(true)))  => Response(context, Right(WhisperResult(false, None)))
      case Response(context, Right(WhisperResponse(false))) => Response(context, Right(WhisperResult(true, None)))
      case Response(context, Left(error))                   => Response(context, Left(error))
    }
  }

  def subscribe(id: String)(using league: League)(using ExecutionContext): Source[ItemListed, Future[Done]] = {
    val uri = Uris.wss.withPath(Uris.wss.path / league.name / id)
    val req = WebSocketRequest(uri, extraHeaders = headers)

    Source.maybe[Message]
      .viaMat(http.webSocketClientFlow(req))(Keep.right)
      .viaMat(wsFlow)(Keep.both)
      .mapMaterializedValue { case (upgradeResponse, closed) =>
        upgradeResponse.flatMap {
          case x if x.response.status == StatusCodes.SwitchingProtocols => closed
          case x => Future.failed(new Exception(s"Unexpected response: ${x.response.status}"))
        }
      }
  }

  private def p(path: Uri.Path): Uri = Uris.base.withPath(Uris.base.path ++ (Uri.Path./ ++ path))

  private def readResponse[T](req: HttpRequest)(using ExecutionContext, Reads[T]): Future[Response[T]] =
    http.readJsonWithResponse[JsValue](req).map { (value, response) =>
      val rateLimit = RateLimit.parse(response).get
      val result =
        value.validate[T].map(Right(_))
          .orElse((value \ "error").validate[ErrorResult].map(Err.fromResult(_, rateLimit)).map(Left(_)))
          .fold(err => throw Exception(s"unable to parse response $value due to $err"), identity)
      log.debug(s"${req.method} returned ${response.status}")
      Response(rateLimit, result)
    }

  private val wsFlow: Flow[Message, ItemListed, Future[Done]] =
    Flow[Message]
      .mapConcat {
        case message: TextMessage.Strict => Some(message.text)
        case _                           => None
      }
      .mapConcat(text => Json.parse(text).asOpt[ItemListed])
      .watchTermination(Keep.right)
}
