"""실제 resource_admission AST의 실패 관측만 합성 정책/메모리로 확인한다."""
import ast
import copy
import hashlib
import inspect
import json
import os
from pathlib import Path
import re
import sys
import types
import unittest

GIB=1024**3
SOURCE=Path(__file__).resolve().parents[1]/'scripts/run_s5_stream_recovery_001.py'

def load_boundary(cap,*,bad_sha=False):
    # 정책 파일 읽기만 이중화한다. 실제 budget 함수의 순서·require·예외는 실행한다.
    tree=ast.parse(SOURCE.read_text());selected=[copy.deepcopy(n) for n in tree.body
        if isinstance(n,(ast.FunctionDef,ast.ClassDef)) and n.name in ('Hold','require','resource_admission')]
    policy=('def calculate_execution_budget(**kwargs):\n    return {"cap_bytes":'+str(cap)+'}\n').encode()
    class PolicyPath:
        def read_bytes(self):return policy
    namespace=dict(hashlib=hashlib,types=types,re=re,Path=Path,os=os,CAPS={'joint_bytes':5*GIB},
                   canonical_path=lambda ignored:PolicyPath())
    exec(compile(ast.fix_missing_locations(ast.Module(body=selected,type_ignores=[])),
                 '<actual-resource-boundary>','exec'),namespace)
    packet={'resource_guard':'<synthetic-policy>','pins':{'<synthetic-policy>':
        '0'*64 if bad_sha else hashlib.sha256(policy).hexdigest()},
        'pg':{'driver_connections':1,'executor_connections':2,'lock_connections':1,
              'work_mem_bytes':8*1024**2,'maintenance_work_mem_bytes':64*1024**2,
              'growth_reserve_bytes':GIB}}
    return namespace,packet

def call(namespace,packet,record):
    # 구버전도 같은 거부에 도달시켜, 없는 keyword가 아니라 관측 누락으로 RED가 난다.
    function=namespace['resource_admission'];kwargs={'memory':{'MemTotal':16*GIB,'MemAvailable':8*GIB}}
    if 'record' in inspect.signature(function).parameters:kwargs['record']=record
    return function(packet,**kwargs)

class ResourceObservation(unittest.TestCase):
    def test_failed_guard_preserves_primary_and_fixed_observations(self):
        namespace,packet=load_boundary(4*GIB);events=[]
        with self.assertRaises(namespace['Hold']):call(namespace,packet,events.append)
        self.assertEqual(len(events),1)
        event=events[0]
        self.assertEqual(event['stage'],'resource:failure')
        self.assertEqual(event['substage'],'cap_check')
        self.assertEqual(event['mem_available_bytes'],8*GIB)
        self.assertEqual(event['mem_total_bytes'],16*GIB)
        self.assertEqual(event['budget_cap_bytes'],4*GIB)
        self.assertEqual(event['required_cap_bytes'],5*GIB)
        self.assertNotIn('below frozen cap',json.dumps(event))
        self.assertNotIn('<synthetic-policy>',json.dumps(event))
        # 관측 writer 오류가 원 Hold를 덮지 않아야 한다.
        primaries=[]
        def broken_record(event):
            primaries.append(sys.exception())
            raise RuntimeError('SYNTHETIC_PRIVATE_WRITER_ERROR')
        with self.assertRaises(namespace['Hold']) as caught:call(namespace,packet,broken_record)
        self.assertIs(caught.exception,primaries[0])
        # 메모리를 읽기 전 실패하면 0이 아니라 미수집 None이어야 한다.
        namespace,bad=load_boundary(5*GIB,bad_sha=True);events=[]
        with self.assertRaises(namespace['Hold']):call(namespace,bad,events.append)
        self.assertEqual(events[0]['substage'],'policy_sha')
        self.assertIsNone(events[0]['mem_available_bytes'])
        self.assertIsNone(events[0]['budget_cap_bytes'])
        namespace,good=load_boundary(5*GIB);events=[]
        self.assertEqual(call(namespace,good,events.append)['cap_bytes'],5*GIB)
        self.assertEqual(events,[])

if __name__=='__main__':unittest.main()
