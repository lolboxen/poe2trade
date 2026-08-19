package poe.stream

import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.Flow
import poe.ContinueGate
import poe.remote.{MetalTrade, Trade}

import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Future
import scala.util.{Failure, Success}

object TeleportToHideout {
  def apply(trade: Trade, continueGate: ContinueGate): Flow[MetalTrade.ItemEnvelope, MetalTrade.ItemEnvelope, NotUsed] =
    Flow[MetalTrade.ItemEnvelope]
      .mapConcat { item =>
        item.listing.hideoutToken.map(item -> _)
      }
      .mapAsync(1) { (item, token) =>
        val continue = continueGate.pause()
        val name = if item.item.name.isEmpty then item.item.baseType else item.item.name
        println(s"teleporting $name for ${item.listing.price.amount} ${item.listing.price.currency}")
        println("item processing is paused. Type 'c' to continue.")

        travel(trade, token).transformWith {
          case Success(Right(rsp)) =>
            if !rsp.contested then println("Travel successful")
            else println("Travel failed")
            continue.map(_ => item)
          case Success(Left(err)) =>
            println(s"Travel failed: $err")
            continue.map(_ => item)
          case Failure(error) =>
            println(s"Travel failed: $error")
            continue.map(_ => item)
        }
      }
      
  private def travel(trade: Trade, token: String, retry: Boolean = true): Future[Trade.Response[MetalTrade.WhisperResult]] =
    trade.travel(token).flatMap {
      case Right(rsp) if rsp.contested && retry => travel(trade, token, false)
      case keep                                 => Future.successful(keep)
    }
}
