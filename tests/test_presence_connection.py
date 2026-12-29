import asyncio
import unittest

from rpc_worker import PypresenceConnection, close_stream_writer
from tests.fakes import FakeWriter


class HangingPresence:
    def __init__(self, client_id, **kwargs) -> None:
        self.client_id = client_id
        self.sock_reader = object()
        self.sock_writer = FakeWriter()
        self.kwargs = kwargs

    async def create_reader_writer(self, ipc_path: str) -> None:
        await asyncio.sleep(5)

    def send_data(self, op, payload) -> None:
        return None


class PresenceConnectionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self.created = []
        self.writers = []

        def factory(client_id, **kwargs):
            presence = HangingPresence(client_id, **kwargs)
            self.created.append(presence)
            self.writers.append(presence.sock_writer)
            return presence

        self.connection = PypresenceConnection(
            "1315800372207419504",
            loop=self.loop,
            timeout=0.2,
            presence_factory=factory,
            ipc_path_resolver=lambda timeout: "/tmp/fake-discord-ipc",
        )

    def tearDown(self) -> None:
        try:
            self.connection.close()
        finally:
            if not self.loop.is_closed():
                self.loop.close()

    def test_connection_timeout_and_resource_cleanup(self) -> None:
        with self.assertRaises(asyncio.TimeoutError):
            self.connection.connect()

        self.assertEqual(len(self.created), 1)
        writer = self.writers[0]
        self.assertTrue(writer.closed)
        self.assertTrue(writer.wait_closed_called)
        self.assertIsNone(self.connection.rpc)
        self.assertFalse(self.loop.is_closed())

    def test_close_does_not_close_worker_event_loop(self) -> None:
        writer = FakeWriter()
        close_stream_writer(writer, self.loop, timeout=0.2)
        self.assertTrue(writer.closed)
        self.assertTrue(writer.wait_closed_called)
        self.assertFalse(self.loop.is_closed())


if __name__ == "__main__":
    unittest.main()
