package poe.stream

import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.Flow
import poe.remote.{MetalTrade, Trade}

object LoadItemDetails {
  def apply(trade: Trade): Flow[MetalTrade.ItemListed, MetalTrade.ItemEnvelope, NotUsed] =
    Flow[MetalTrade.ItemListed]
      .mapAsync(1)(x => trade.fetch(x.result))
      .mapConcat {
        case Right(rsp) => rsp.result
        case Left(err) =>
          log.warn("unable to fetch item details due to {}", err)
          Seq.empty
      }
}
