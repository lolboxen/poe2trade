package poe

import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.actor.typed.Scheduler
import org.apache.pekko.actor.typed.scaladsl.adapter.ClassicActorSystemOps
import org.apache.pekko.stream.{KillSwitches, Materializer, OverflowStrategy}
import org.apache.pekko.stream.scaladsl.{Flow, Keep, MergeHub, Sink}
import org.apache.pekko.stream.typed.scaladsl.ActorSource
import com.google.inject.Guice
import net.codingwell.scalaguice.InjectorExtensions.ScalaInjector
import org.slf4j.LoggerFactory
import poe.module.{Core, TradeApi}
import poe.remote.MetalTrade.League
import poe.remote.{MetalTrade, Trade}
import poe.stream.{LoadItemDetails, TeleportToHideout}

import scala.concurrent.ExecutionContext
import scala.jdk.CollectionConverters.*

object App {
  private val log = LoggerFactory.getLogger(App.getClass)

  def main(args: Array[String]): Unit = {
    val config = ConfigFactory.load()

    val injector = Guice.createInjector(
      Core(config),
      TradeApi(config)
    )

    given system: ActorSystem = injector.instance[ActorSystem]
    given ExecutionContext = injector.instance[ExecutionContext]
    given Scheduler = injector.instance[Scheduler]
    given Materializer = injector.instance[Materializer]
    val trade = injector.instance[Trade]

    given League = MetalTrade.League(config.getString("poe2.league"))

    val continueGate = ContinueGate()
    val skipGate = SkipGate()

    val ((monitorInput, monitorSwitch), monitorDone) =
      MergeHub
        .source[MetalTrade.ItemListed](perProducerBufferSize = 16)
        .filterNot(_ => skipGate.isEnabled)
        .via(LoadItemDetails(trade))
        .map { item =>
          val name = if item.item.name.isEmpty then item.item.baseType else item.item.name
          println(s"listed $name for ${item.listing.price.amount} ${item.listing.price.currency}")
          item
        }
        .via(itemFilter)
        .via(TeleportToHideout(trade, continueGate))
        .viaMat(KillSwitches.single)(Keep.both)
        .toMat(Sink.ignore)(Keep.both)
        .run()

    monitorDone.onComplete(x => println(s"monitor stopped with $x"))

    val registry = system.spawn(QueryRegistry(trade, monitorInput), "query-registry")
    val control = Control(continueGate, skipGate, registry)

    listenForRegistryEvents(registry)

    config.getStringList("poe2.queries").asScala.zipWithIndex
      .foreach((query, idx) =>
        control.watch(idx.toString, query)
      )

    log.info("running")
    Repl(control, onQuit = () => {
      monitorSwitch.shutdown()
      monitorDone.onComplete(_ => system.terminate())
    })
  }

  private val itemFilter: Flow[MetalTrade.ItemEnvelope, MetalTrade.ItemEnvelope, NotUsed] =
    Flow[MetalTrade.ItemEnvelope]
//      .filterNot(_.listing.price.currency == Currency.ChaosOrb)

  private def listenForRegistryEvents(registry: QueryRegistry.Ref)(using Materializer): Unit = {
    ActorSource
      .actorRef[QueryRegistry.Event](
        { case QueryRegistry.Event.Bye => () },
        PartialFunction.empty,
        64,
        OverflowStrategy.fail
      )
      .mapMaterializedValue { self =>
        registry ! QueryRegistry.Protocol.Subscribe(self)
        self
      }
      .toMat {
        Sink.foreach {
          case QueryRegistry.Event.Snapshot(_)     =>
          case QueryRegistry.Event.Starting(_)     =>
          case QueryRegistry.Event.Connected(d)    => log.info("query registry connected to {}", d.name)
          case QueryRegistry.Event.Stopped(d)      => log.info("query registry stopped from {}", d.name)
          case QueryRegistry.Event.Failed(d, _)    => log.error("query registry failed from {}", d.name)
          case QueryRegistry.Event.Bye             => log.info("query registry stopped")
        }
      }(Keep.both)
      .run()
  }
}
