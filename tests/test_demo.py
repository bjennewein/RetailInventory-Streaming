import io
import json
from pathlib import Path
import sqlite3
import unittest
from unittest.mock import Mock, patch

import inventory as demo


class Demo(unittest.TestCase):
    def setUp(self):
        self.records = []
        self.reader = Mock()
        self.reader.list_topics.return_value.topics = {
            demo.TOPIC: Mock(error=None, partitions={0: None})}
        self.reader.get_watermark_offsets.side_effect = lambda *a, **kw: (0, len(self.records))
        self.reader.assign.side_effect = lambda _: setattr(self.reader.poll, "side_effect", iter(self.records))
        self.writer = Mock()
        self.writer.produce.side_effect = self.append
        self.writer.flush.return_value = 0
        self.enterContext(patch.object(demo, "Consumer", return_value=self.reader))
        self.enterContext(patch.object(demo, "Producer", return_value=self.writer))
        self.enterContext(patch("sys.stdout", new_callable=io.StringIO))

    def append(self, topic, key, value, on_delivery):
        self.assertEqual(topic, "inventory_events")
        message = Mock()
        message.error.return_value = None
        message.offset.return_value = len(self.records)
        message.key.return_value = key
        message.value.return_value = value
        self.records.append(message)
        on_delivery(None, message)

    def test_balances(self):
        # Exercise the actual aggregation with SQLite equivalents for Flink decoding.
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.execute("CREATE TABLE inventory_events (key TEXT, val TEXT)")
        db.create_function("CONCAT", -1, lambda *args: "".join(args))
        sql = Path("flink/demo.sql").read_text().split(";", 1)[1]
        sql = (sql.replace("JSON_VALUE", "json_extract").replace(" NULL ON ERROR", "")
               .replace("TRY_CAST", "CAST").replace(" AS STRING", " AS TEXT"))
        for step, expected in zip(demo.STEPS, [100, 40, 10, 9, 34], strict=True):
            before = len(self.records)
            demo.run({}, step)
            demo.run({}, step)
            demo.run({}, "consume")
            self.assertEqual(len(self.records), demo.STEPS[step][1])
            for record in self.records[before:]:
                db.execute("INSERT INTO inventory_events VALUES (?, ?)",
                           (record.key().decode(), record.value().decode()))
            rows = {(s,p): (n,flag) for s,p,n,flag in db.execute(sql)}
            self.assertEqual(len(rows), 15)
            self.assertEqual(rows.pop(("STORE-001","SKU-001")), (expected, expected < 10))
            self.assertEqual(set(rows.values()), {(100, 0)})

    def test_resume(self):
        demo.run({}, "init")
        del self.records[7:]
        demo.run({}, "init")
        self.assertEqual(len(self.records), 15)
        demo.run({}, "consume")

    def test_refuse_skip_or_corruption(self):
        with self.assertRaises(RuntimeError):
            demo.run({}, "online")
        demo.run({}, "init")
        self.records[0].key.return_value = b"wrong"
        with self.assertRaises(ValueError):
            demo.run({}, "store")
        self.records[0].value.return_value = b"{"
        with self.assertRaises(json.JSONDecodeError):
            demo.run({}, "store")
        self.assertEqual(len(self.records), 15)

    def test_delivery_failure_stops_batch(self):
        self.writer.flush.return_value = 1
        with self.assertRaises(RuntimeError):
            demo.run({}, "init")
        self.assertEqual(len(self.records), 1)

    def test_config_in_memory(self):
        data = "# test\nsecurity.protocol=SASL_SSL\nexample=a=b\n"
        with patch.object(Path, "open", return_value=io.StringIO(data)):
            self.assertEqual(demo.read_config("fixture")["example"], "a=b")
        with patch.object(Path, "open", return_value=io.StringIO("security.protocol=PLAINTEXT")):
            with self.assertRaises(ValueError):
                demo.read_config("fixture")
