package poe.extensions

import org.apache.pekko.http.scaladsl.model.{ContentTypeRange, HttpResponse, Uri}
import org.apache.pekko.http.scaladsl.unmarshalling.{FromEntityUnmarshaller, Unmarshal, Unmarshaller}
import org.apache.pekko.stream.Materializer
import play.api.libs.json.{Json, Reads}

import scala.concurrent.{ExecutionContext, Future}

object HttpResponseOps {
  // lenient string unmarshalled accepting any content type
  given FromEntityUnmarshaller[String] = Unmarshaller.stringUnmarshaller.forContentTypes(ContentTypeRange.*)

  extension (value: HttpResponse) {
    def as[T](uri: Uri)(using Reads[T], ExecutionContext, Materializer): Future[(T, HttpResponse)] =
      Unmarshal(value).to[String].map { body =>
        try {
          Json.parse(body).as[T] -> value
        } catch {
          case ex: Throwable => throw Exception(s"unable to parse response to $uri, status ${value.status} body $body", ex)
        }
      }
  }
}
