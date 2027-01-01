from datetime import datetime,timezone
import unittest
from uuid import UUID
from events import lifecycle,validate


class Contract(unittest.TestCase):
    def setUp(self):
        self.args=(UUID(int=5),UUID(int=8),"A",111,datetime(2026,1,1,tzinfo=timezone.utc))
        self.path=list(lifecycle(*self.args))

    def test_deterministic(self):
        self.assertEqual(self.path,list(lifecycle(*self.args)))

    def test_identity(self):
        self.assertEqual(len({e["event_id"] for e in self.path}),4)
        self.assertEqual(len({e["order_id"] for e in self.path}),1)

    def test_delivered(self):
        self.assertEqual([e["sequence"] for e in self.path],[1,2,3,4])
        for e in self.path:
            self.assertEqual(validate(e).tzinfo,timezone.utc)

    def test_cancelled(self):
        self.assertEqual([e["sequence"] for e in lifecycle(*self.args,cancel=True)],[1,2,5])

    def test_invalid(self):
        for patch in (dict(status="shipped"),dict(version=1),dict(city="unknown"),
                      dict(amount_paise=0),dict(amount_paise=True),dict(event_id="broken"),
                      dict(event_ts="2026-01-01T00:00:00"),dict(sequence=7)):
            with self.subTest(patch=patch),self.assertRaises(ValueError):
                validate(self.path[0]|patch)
