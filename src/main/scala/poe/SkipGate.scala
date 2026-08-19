package poe

class SkipGate {
  @volatile private var skip: Boolean = false

  def enable(): Boolean = {
    val old = skip
    skip = true
    !old
  }

  def disable(): Boolean = {
    val old = skip
    skip = false
    old
  }

  def isEnabled: Boolean = skip
}
