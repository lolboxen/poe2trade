package poe.extensions

import org.apache.pekko.http.scaladsl.HttpExt
import org.apache.pekko.http.scaladsl.model.{HttpRequest, HttpResponse}
import org.apache.pekko.stream.Materializer
import play.api.libs.json.Reads
import poe.extensions.HttpResponseOps.as

import scala.concurrent.{ExecutionContext, Future}

object HttpExtOps {
  extension (http: HttpExt) {
    def readJson[T](req: HttpRequest)(using Reads[T], ExecutionContext, Materializer): Future[T] =
      readJsonWithResponse[T](req).map(_._1)

    def readJsonWithResponse[T](req: HttpRequest)
                               (using Reads[T], ExecutionContext, Materializer): Future[(T, HttpResponse)] =
      http.singleRequest(req).flatMap(_.as[T](req.uri))
  }
}
