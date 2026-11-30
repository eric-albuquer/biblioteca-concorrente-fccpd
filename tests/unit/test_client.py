import unittest
from collections import deque
from unittest.mock import Mock

from biblioteca_distribuida.client import LibraryClient


class LibraryClientTests(unittest.TestCase):
    def test_wait_for_continues_after_poll_interval_timeout(self):
        client = object.__new__(LibraryClient)
        client._events = deque()
        expected = {"request_id": "request-1", "status": "EMPRESTIMO_LIBERADO"}
        client.receive = Mock(side_effect=[TimeoutError(), expected])

        response = client.wait_for("request-1", timeout=5)

        self.assertEqual(expected, response)
        self.assertEqual(2, client.receive.call_count)


if __name__ == "__main__":
    unittest.main()
