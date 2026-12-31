"""Combine compatible subscription requests without sharing facts or caches between jobs."""
import json
import threading
import time
from contextvars import ContextVar
from concurrent.futures import Future
from fastapi import HTTPException
from backend import listing_runtime

session=ContextVar('listing_batch',default=None)
_lock=threading.Lock()
_pending={}


class Session:
    def __init__(self,group,mode,report=None):
        self.group=group
        self.mode=mode
        self.report=report
        self.stats={'calls':0,'shared':0,'seconds':{}}

    def request(self,send,system,prompt,schema):
        stage=('字段' if system.startswith('Extract product') else '复核' if system.startswith('You check')
               else '修复' if 'Rewrite ONLY' in system else '文案')
        start=time.monotonic()
        ticket=Future()
        key=(self.group,self.mode,system)
        entry=(ticket,self,json.loads(prompt),schema,listing_runtime.checkpoint.get())
        with _lock:
            group=_pending.get(key)
            if group is None or self.mode=='premium' or len(prompt)>24000:
                group=[]
                if self.mode!='premium' and len(prompt)<=24000:
                    _pending[key]=group
            group.append(entry)
            leader=len(group)==1
            if len(group)>=4:
                _pending.pop(key,None)
        if leader:
            if self.mode!='premium':
                time.sleep(.65)
            with _lock:
                if _pending.get(key) is group:
                    del _pending[key]
            try:
                if len(group)==1:
                    ticket.set_result(send(system,prompt,schema))
                else:
                    self.dispatch(send,system,group)
            except Exception as exc:
                for future,*_ in group:
                    if not future.done():
                        future.set_exception(exc)
        try:
            return ticket.result()
        finally:
            times=self.stats['seconds']
            times[stage]=round(times.get(stage,0)+time.monotonic()-start,1)
            if self.report:
                self.report(self.stats)

    @staticmethod
    def dispatch(send,system,group):
        def check():
            active=False
            for *_,callback in group:
                try:
                    if callback:
                        callback()
                    active=True
                except listing_runtime.Interrupted:
                    continue
            if not active:
                raise listing_runtime.Interrupted()
        data={}
        properties={}
        for i,(_,owner,body,schema,_) in enumerate(group):
            owner.stats['shared']+=1
            data[f'item{i}']=body
            properties[f'item{i}']=schema
        wrapper=dict(type='object',properties=properties,required=list(properties),additionalProperties=False)
        token=listing_runtime.checkpoint.set(check)
        try:
            result=send(system+'\nApply the instructions independently inside each item. Return a keyed object. Never share facts, numbers, colors or text across items.',
                        json.dumps(data,ensure_ascii=False),wrapper)
        finally:
            listing_runtime.checkpoint.reset(token)
        for key,(future,_,_,schema,callback) in zip(data,group):
            try:
                if callback:
                    callback()
                value=result.get(key)
                if not isinstance(value,dict) or set(value)!=set(schema['required']):
                    raise HTTPException(502,'批量响应缺少本款字段')
                future.set_result(value)
            except Exception as exc:
                future.set_exception(exc)
