"""The one interface every inverter adapter implements.

Nothing upstream of an adapter (poller, originator, dashboard) may import a vendor module.
They call adapter_factory.get_adapter() and talk to whatever comes back through these two
methods. That is what makes "any brand fits" true: a new vendor is one new subclass plus one
line in the factory, and nothing else in the repo changes.

The two methods:
  pull()  -> returns one reading as an 11-field dict
  push()  -> takes a command dict ({"command", "value"}) and returns a result dict
             (success, detail)
"""
from abc import ABC, abstractmethod


class InverterAdapter(ABC):
    name: str = "base"

    @abstractmethod
    def pull(self) -> dict:
        """Return one reading as an 11-field dict."""

    @abstractmethod
    def push(self, command: dict) -> dict:
        """Accept a command dict; return a result dict.

        Never raises: a failed write is a result with success false and the reason in detail.
        """
