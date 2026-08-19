package poe

import org.jline.reader.{EndOfFileException, LineReaderBuilder, UserInterruptException}
import org.jline.reader.impl.completer.StringsCompleter
import org.jline.terminal.TerminalBuilder

object Repl {
  def apply(control: Control, onQuit: () => Unit): Unit =
    Thread.ofPlatform().name("poe-command-console").daemon(true).start { () =>
      val terminal = TerminalBuilder.builder().system(true).build()
      val reader = LineReaderBuilder.builder()
        .terminal(terminal)
        .completer(StringsCompleter("c", "se", "sd", "help", "quit"))
        .build()

      try {
        var running = true
        while (running) {
          try {
            reader.readLine("poe> ").trim match {
              case "c" if control.continueGate.continue() => println("Item processing resumed.")
              case "c"                                    => println("Item processing is not paused.")
              case "se" if control.skipGate.enable()      => println("Item processing is inactive.")
              case "se"                                   => println("Item processing is already inactive.")
              case "sd" if control.skipGate.disable()     => println("Item processing is active.")
              case "sd"                                   => println("Item processing is already active.")
              case "quit"                                 =>
                running = false
                onQuit()
              case "help"                                 =>
                println("c - continue processing the current item")
                println("se - skip processing items")
                println("sd - resume processing items")
                println("quit - stop monitoring and exit")
              case ""                                     => ()
              case command                                => println(s"Unknown command: $command")
            }
          } catch {
            case _: UserInterruptException => ()
            case _: EndOfFileException     => running = false
          }
        }
      } finally terminal.close()
    }
}
