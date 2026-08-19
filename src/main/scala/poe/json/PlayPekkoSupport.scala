package poe.json

import org.apache.pekko.http.scaladsl.marshalling.{Marshaller, ToEntityMarshaller}
import org.apache.pekko.http.scaladsl.model.{MediaTypes, MessageEntity}
import org.apache.pekko.http.scaladsl.server.{Rejection, RejectionError}
import org.apache.pekko.http.scaladsl.unmarshalling.{FromEntityUnmarshaller, FromStringUnmarshaller, Unmarshaller}
import play.api.libs.json.*

import scala.concurrent.Future
import scala.util.{Failure, Success, Try}

object PlayPekkoSupport {
  case object MalformedJson extends Rejection

  case class InvalidJson(error: JsError) extends Rejection

  private val jsonStringMarshaller: Marshaller[String, MessageEntity] =
    Marshaller.oneOf(MediaTypes.`application/json`)(Marshaller.stringMarshaller)

  given jsValueStringUnmarshaller: FromStringUnmarshaller[JsValue] =
    Unmarshaller.withMaterializer[String, JsValue](_ => _ => s =>
      Try(Json.parse(s)) match {
        case Success(json) => Future.successful(json)
        case Failure(_)    => Future.failed(RejectionError(MalformedJson))
      })

  given jsValueUnmarshaller: FromEntityUnmarshaller[JsValue] =
    Unmarshaller.stringUnmarshaller
      .forContentTypes(MediaTypes.`application/json`)
      .andThen(jsValueStringUnmarshaller)

  given jsonUnmarshaller[T](using reader: Reads[T]): FromEntityUnmarshaller[T] =
    jsValueUnmarshaller.flatMap(_ => _ => json =>
      reader.reads(json) match {
        case JsSuccess(value, _) => Future.successful(value)
        case x @ JsError(_) => Future.failed(RejectionError(InvalidJson(x)))
      })

  given jsonMarshaller[T](using writer: Writes[T]): ToEntityMarshaller[T] =
    jsonStringMarshaller.compose(Json.stringify).compose(writer.writes)

  given Writes[JsPath] = Writes(x => JsString(x.toJsonString))
  given Writes[JsError] = Writes { x =>
    JsArray(
      x.errors
        .map((path, errors) => path -> errors.flatMap(_.messages))
        .map((path, errors) => Json.obj("path" -> path, "errors" -> errors)))
  }
}
