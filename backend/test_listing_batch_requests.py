import json
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from backend import listing_batch as batch
from fastapi import HTTPException


class BatchTest(unittest.TestCase):
    def together(self,send,groups=('x','x','x','x')):
        gate=Barrier(len(groups))
        def task(i):
            owner=batch.Session(groups[i],'standard')
            gate.wait()
            try:
                return owner.request(send,'rules',json.dumps({'id':i}),{'required':['id']})
            except HTTPException as exc:
                return exc.status_code
        with ThreadPoolExecutor(len(groups)) as pool:
            return list(pool.map(task,range(len(groups))))

    def test_routing(self):
        calls=[]
        def send(system,prompt,schema):
            calls.append(schema)
            return json.loads(prompt)
        self.assertEqual(self.together(send),[{'id':i} for i in range(4)])
        self.assertEqual(len(calls),1)
        self.together(send,['a','b'])
        self.assertEqual(len(calls),3)

    def test_missing(self):
        def send(system,prompt,schema):
            return {k:v for k,v in json.loads(prompt).items() if v['id']!=2}
        self.assertEqual(self.together(send),[{'id':0},{'id':1},502,{'id':3}])

    def test_failure(self):
        def send(*_):
            raise HTTPException(503,'offline')
        self.assertEqual(self.together(send),[503]*4)
