package poe

import com.typesafe.config.{Config, ConfigFactory as TFConfigFactory}

import java.io.File

object ConfigFactory {
  def load(): Config = {
    val overrides = overridePath
      .map(path => TFConfigFactory.parseFile(new File(path)))
      .getOrElse(TFConfigFactory.empty())
    TFConfigFactory.load(overrides.withFallback(TFConfigFactory.defaultApplication()))
  }

  def overridePath: Option[String] =
    sys.env.get("CONFIG_OVERRIDE").orElse(sys.props.get("config.override"))
}
