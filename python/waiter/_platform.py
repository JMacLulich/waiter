"""OS event sources. macOS uses kqueue; Linux is not written yet and fails loudly, never sleeps."""
import os
import select
import sys

if sys.platform != "darwin":
    _MSG = "waiter: Linux is not supported yet (pidfd/inotify module not written)"

    def exit_wait(pid, timeout):
        raise NotImplementedError(_MSG)

    def dir_watch(path):
        raise NotImplementedError(_MSG)
else:
    def _wait(kq, change, timeout):
        return kq.control([change] if change else None, 1, timeout)

    def exit_wait(pid, timeout):
        """Block until pid exits or timeout (seconds, None = forever). True if it exited."""
        kq = select.kqueue()
        try:
            ev = select.kevent(pid, select.KQ_FILTER_PROC, select.KQ_EV_ADD | select.KQ_EV_ONESHOT,
                               select.KQ_NOTE_EXIT)
            return bool(_wait(kq, ev, timeout))
        except ProcessLookupError:
            return True  # already gone
        finally:
            kq.close()

    class dir_watch:
        """Wakes on any change to directory path: register first, then re-check."""

        def __init__(self, path):
            self.fd = os.open(path, os.O_RDONLY)
            self.kq = select.kqueue()
            self.ev = select.kevent(self.fd, select.KQ_FILTER_VNODE, select.KQ_EV_ADD | select.KQ_EV_CLEAR,
                                    select.KQ_NOTE_WRITE | select.KQ_NOTE_EXTEND | select.KQ_NOTE_RENAME)
            self.kq.control([self.ev], 0, 0)

        def wait(self, timeout):
            return bool(self.kq.control(None, 1, timeout))

        def close(self):
            self.kq.close()
            os.close(self.fd)
