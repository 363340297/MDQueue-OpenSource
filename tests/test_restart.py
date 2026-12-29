from http.client import HTTPConnection
from pathlib import Path
import errno
import socket
from tempfile import TemporaryDirectory
from threading import Thread
from unittest import TestCase

from mdqueue_core.service import DemoService
from mdqueue_core.web import LocalServer


class Restart(TestCase):
    def test_exclusive_and_immediate(self):
        with TemporaryDirectory() as tmp:
            service = DemoService(Path(tmp))
            port = 0
            for _ in range(3):
                with LocalServer(service, port) as server:
                    port = server.server_port
                    self.assertEqual(server.server_address, ("127.0.0.1", port))
                    if hasattr(socket, "SO_REUSEPORT"):
                        self.assertEqual(server.socket.getsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT),0)
                    with self.assertRaisesRegex(OSError, "Loopback port busy") as e:
                        LocalServer(service,port)
                    self.assertEqual(e.exception.errno,errno.EADDRINUSE)
                    worker=Thread(target=server.handle_request,daemon=True)
                    worker.start()
                    client=HTTPConnection("127.0.0.1",port,timeout=3)
                    client.request("GET","/api/mode")
                    reply=client.getresponse()
                    self.assertEqual(reply.status,200)
                    reply.read()
                    worker.join(3)
                    self.assertFalse(worker.is_alive())
                    client.close()
