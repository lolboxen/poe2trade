package poe.module

import com.google.inject.{AbstractModule, Singleton}
import com.typesafe.config.Config
import net.codingwell.scalaguice.ScalaModule
import poe.remote.{PekkoHttpTrade, MetalTrade, Trade}

class TradeApi(config: Config) extends AbstractModule with ScalaModule {
  override def configure(): Unit = {
    val auth = MetalTrade.Authorization.fromConfig(config.getConfig("poe2"))

    bind[MetalTrade.Authorization].toInstance(auth)
    bind[MetalTrade].to[PekkoHttpTrade]
    bind[Trade].in[Singleton]()
  }
}
