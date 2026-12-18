"""Real local PySpark tests; no Kafka/Postgres container required for this layer."""
import json
import random
import unittest
from ruangsuhu.source import dataset_rows,metadata_rows
from ruangsuhu.spark_jobs import make_spark,calculate
from ruangsuhu.simulator import quality_events,normal_events

class SparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=make_spark("RuangSuhu-test")
        cls.meta=metadata_rows()[1]
    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
    def compute(self,rows,source):
        raw=[(i,json.dumps(r)) for i,r in enumerate(rows,1)]
        return calculate(self.spark,raw,self.meta,source)
    def test_baseline(self):
        result,summary,windows,c=self.compute(dataset_rows("baseline"),"baseline")
        self.assertEqual(c,{"valid":955,"invalid":45,"duplicate":0,"conflict":0})
        self.assertEqual(len(summary),57)
        a=next(r for r in summary if r.room_id=="A-34")
        self.assertEqual(a["count"],16);self.assertEqual(a.average,21.81)
        self.assertTrue(windows)
    def test_synthetic(self):
        result,summary,_,c=self.compute(dataset_rows("synthetic"),"synthetic")
        self.assertEqual(c,{"valid":4,"invalid":2,"duplicate":1,"conflict":0})
        self.assertEqual({r.room_id:r.average for r in summary},{"R101":30.0,"R102":26.0})
    def test_stream_late_conflict(self):
        rows=quality_events()
        _,_,_,before=self.compute(rows[:6],"stream")
        self.assertEqual(before["valid"],2)
        _,_,wins,after=self.compute(rows,"stream")
        self.assertEqual(after,{"valid":1,"invalid":3,"duplicate":1,"conflict":2})
        self.assertEqual(sum(w["count"] for w in wins),1)
    def test_sensor_batch(self):
        from ruangsuhu.sensor_batch import aggregate
        rows = [("R101", 0, "a", 24.), ("R101", 0, "a", 26.),
                ("R101", 600, "b", 29.), ("R102", 0, "c", 27.)]
        actual = {(r[0], r[1]): tuple(r[3:]) for r in aggregate(self.spark, rows)}
        self.assertEqual(actual, {("R101",0):(2,25.,24.,26.),
                                  ("R101",600):(1,29.,29.,29.),
                                  ("R102",0):(1,27.,27.,27.)})

    def test_full_dataset(self):
        _,_,_,c=self.compute(dataset_rows("historical"),"historical")
        self.assertEqual(c,{"valid":3195,"invalid":6805,"duplicate":0,"conflict":0})
if __name__=="__main__":unittest.main()
