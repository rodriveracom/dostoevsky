"""The disconnect proxy, without a broker: the fault must not depend on how TCP splits the publish."""
import socket
import threading
import time
import unittest

from disconnect import Proxy


class FragmentedPublishTest(unittest.TestCase):
    def test_a_publish_split_into_small_writes_is_delivered_and_its_reply_cut(self):
        received = bytearray()
        with socket.create_server(("127.0.0.1", 0)) as server:
            def serve():
                connection, _ = server.accept()
                with connection:
                    while len(received) < 512 and (data := connection.recv(65536)):
                        received.extend(data)
                    connection.sendall(b"ack")

            serving = threading.Thread(target=serve, daemon=True)
            serving.start()
            proxy = Proxy("127.0.0.1:%d" % server.getsockname()[1])
            try:
                host, port = proxy.addr.split(":")
                with socket.create_connection((host, int(port)), timeout=10) as client:
                    proxy.armed.set()
                    for _ in range(8):
                        client.sendall(b"x" * 64)
                        time.sleep(0.02)
                    self.assertEqual(client.recv(16), b"", "the reply reached the client")
                serving.join(10)
                self.assertTrue(proxy.cut.is_set())
                self.assertEqual(bytes(received), b"x" * 512)
            finally:
                proxy.close()


if __name__ == "__main__":
    unittest.main()
