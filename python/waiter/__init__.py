"""Waits that end on an event, never on a sleep. The bound only limits the wait (seconds)."""
from ._core import (FOREVER, InvalidArgument, StreamResult, WaitClosed, WaitError, WaitSystemError, WaitTimeout,
                    WaitUnsupported, wait_for_condition, wait_for_duration, wait_for_exit, wait_for_file,
                    wait_for_pid_exit, wait_for_port, wait_for_ready, wait_for_stream)

__all__ = ["FOREVER", "InvalidArgument", "StreamResult", "WaitClosed", "WaitError", "WaitSystemError",
           "WaitTimeout", "WaitUnsupported", "wait_for_condition", "wait_for_duration", "wait_for_exit",
           "wait_for_file", "wait_for_pid_exit", "wait_for_port", "wait_for_ready", "wait_for_stream"]
