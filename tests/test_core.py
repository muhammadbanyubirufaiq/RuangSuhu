import json
import threading
import unittest
from urllib.error import HTTPError
from werkzeug.serving import make_server
from ruangsuhu.api import create_app
from ruangsuhu.acquisition import fetch_pages,batch_records
from ruangsuhu.quality import inspect_payload
from ruangsuhu.source import dataset_rows,metadata_rows
from ruangsuhu.simulator import quality_events,normal_events
import random

class CoreTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app=create_app(token="test-only-not-a-secret")
        cls.server=make_server("127.0.0.1",0,cls.app,threaded=True)
        cls.thread=threading.Thread(target=cls.server.serve_forever,daemon=True)
        cls.thread.start()
        cls.base=f"http://127.0.0.1:{cls.server.server_port}"
    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown();cls.thread.join()
    def test_full_csv(self):
        self.assertEqual(len(dataset_rows("historical")),10000)
        self.assertEqual(len(dataset_rows("baseline")),1000)
        m=dict(metadata_rows()[1])
        self.assertEqual(sum(r["device_id"] not in m for r in dataset_rows("historical")),6649)
    def test_api_auth(self):
        client=self.app.test_client()
        self.assertEqual(client.get("/api/readings").status_code,401)
        self.assertEqual(client.get("/api/readings",headers={"Authorization":"Bearer bad"}).status_code,401)
    def fetch(self,dataset,scenario="normal",page_size=250,timeout=2,token="test-only-not-a-secret"):
        return fetch_pages(dataset,scenario,base=self.base,token=token,page_size=page_size,timeout=timeout)
    def test_batch_api(self):
        self.assertEqual(len(self.fetch("historical")),10000)
    def test_empty_page(self):
        self.assertEqual(self.fetch("baseline","empty"),dataset_rows("baseline"))
    def test_timeout_is_failure(self):
        with self.assertRaises((TimeoutError,OSError)):
            self.fetch("baseline","timeout",timeout=0.1)
    def test_auth_is_failure(self):
        with self.assertRaises(HTTPError) as ex:self.fetch("baseline","auth")
        self.assertEqual(ex.exception.code,401)
    def test_immutable_keys(self):
        self.assertEqual(batch_records(dataset_rows("baseline")),batch_records(dataset_rows("baseline")))
        self.assertEqual(len(set(k for k,_ in batch_records(dataset_rows("baseline")))),1000)
    def test_quality_strict(self):
        valid=normal_events(random.Random(1),1)[0]
        self.assertIsNone(inspect_payload(json.dumps(valid),False)[-1])
        for value in (None,True,"25",150,-1):
            bad={**valid,"temperature":value}
            self.assertIsNotNone(inspect_payload(json.dumps(bad),False)[-1])
        self.assertIsNotNone(inspect_payload("not-json",False)[-1])
    def test_naive_timestamp(self):
        row={"event_id":"E","device_id":"D01","temperature":25,"timestamp":"2021-01-01T10:00:00"}
        good=inspect_payload(json.dumps(row),True)
        self.assertIsNone(good[-1]);self.assertIsNone(good[3])
        self.assertIsNotNone(inspect_payload(json.dumps(row),False)[-1])
    def test_simulated_faults(self):
        f=quality_events()
        self.assertEqual(len(f),7);self.assertEqual(f[0],f[1]);self.assertEqual(f[5]["event_id"],f[6]["event_id"]);self.assertNotEqual(f[5],f[6])

if __name__=="__main__":unittest.main()
