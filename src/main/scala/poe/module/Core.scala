package poe.module

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.actor.typed.Scheduler
import org.apache.pekko.actor.typed.scaladsl.adapter.ClassicActorSystemOps
import org.apache.pekko.http.scaladsl.{Http, HttpExt}
import org.apache.pekko.stream.Materializer
import com.google.inject.AbstractModule
import com.typesafe.config.Config
import net.codingwell.scalaguice.ScalaModule
import org.slf4j.{Logger, LoggerFactory}

import scala.concurrent.ExecutionContext

class Core(config: Config) extends AbstractModule with ScalaModule {

  val log: Logger = LoggerFactory.getLogger(getClass)

  override def configure(): Unit = {
    bind[Config].toInstance(config)

    given system: ActorSystem = ActorSystem("divine-printer", config)

    bind[ActorSystem].toInstance(system)
    bind[Materializer].toInstance(summon[Materializer])
    bind[Scheduler].toInstance(system.toTyped.scheduler)

    bind[ExecutionContext].toInstance(system.dispatcher)

    val http = Http()
    bind[HttpExt].toInstance(http)
  }
}
