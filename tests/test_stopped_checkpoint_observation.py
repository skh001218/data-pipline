"""실제 wait loop와정상완료caller AST로checkpoint관측순서를확인한다. JVM/DB없음."""
import ast
import copy
from pathlib import Path
from types import SimpleNamespace
import unittest

SOURCE=Path(__file__).resolve().parents[1]/'scripts/run_s5_stream_recovery_001.py'
class CheckpointHoldError(ValueError):pass

class Query:
    def __init__(self,no_progress=False):
        self.isActive=True;self.reads=0;self.stops=0;self.completed=False;self.no_progress=no_progress
    def exception(self):return None
    @property
    def lastProgress(self):
        self.reads+=1
        if self.no_progress or self.reads==1:return None
        self.completed=True
        return SimpleNamespace(batchId=7)
    def stop(self):self.stops+=1;self.isActive=False

def exercise(*,handoff=False,refuse=False,wrong_id=False,missing_commit=False,no_progress=False):
    tree=ast.parse(SOURCE.read_text());worker=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='real_worker')
    wait=next(n for n in ast.walk(worker) if isinstance(n,ast.FunctionDef) and n.name=='observe_until')
    outer=next(n for n in ast.walk(worker) if isinstance(n,ast.If) and any(isinstance(s,ast.Assign)
        and isinstance(s.value,ast.Call) and isinstance(s.value.func,ast.Name) and s.value.func.id=='observe_until'
        and s.value.args and isinstance(s.value.args[0],ast.Constant) and s.value.args[0].value==2 for s in n.orelse))
    end=next(i for i,s in enumerate(outer.orelse) if isinstance(s,ast.Assign)
        and any(isinstance(t,ast.Name) and t.id=='before_final' for t in s.targets))
    base=[copy.deepcopy(n) for n in tree.body if isinstance(n,(ast.ClassDef,ast.FunctionDef)) and n.name in ('Hold','require','_checkpoint_has')]
    base.append(copy.deepcopy(wait));query=Query(no_progress);reads=[];clock=[0.0];events=[];original=CheckpointHoldError('SYNTHETIC_ACTIVE_CHECKPOINT_OR_PERSISTENT_REFUSAL')
    def physical(case):
        reads.append(query.isActive)
        if refuse or (query.isActive and not (handoff and query.completed)):raise original
        return {'query_id':'other' if wrong_id else 'query-1','logs':{'commits':{} if missing_commit else {'7':'synthetic-committed'}}}
    def sleep(delay):clock[0]+=delay
    target=1 if handoff else 2
    state={'progress':[{'next_offset':target}],'batch_ledger':[{'empty':False,'hi':target-1,'batch_id':7}]}
    ns={'p':SimpleNamespace(monotonic=lambda:clock[0],sleep=sleep,physical_checkpoint=physical),
        'query':query,'snapshot':lambda:state,'case':{'fault_point':3 if handoff else 2},'deadline':0.25,
        'query_id':'query-1','run_id':'run-1','capture':lambda label:{'end_offset_exclusive':2},
        'record':events.append,'fault':[],'paths':{'error':'<synthetic-memory>'}}
    exec(compile(ast.fix_missing_locations(ast.Module(body=base,type_ignores=[])),'<actual-wait>','exec'),ns)
    try:
        if handoff:ns['observe_until'](1)
        else:exec(compile(ast.fix_missing_locations(ast.Module(body=copy.deepcopy(outer.orelse[:end]),type_ignores=[])),
                          '<actual-final-stop-and-checkpoint-prefix>','exec'),ns)
        status='PASS'
    except Exception as error:status=type(error).__name__
    return {'status':status,'read_active':reads,'stop_calls':query.stops,'active':query.isActive,'progress_reads':query.reads}

class StoppedCheckpoint(unittest.TestCase):
    def test_checkpoint_timing_retains_final_refusals(self):
        result=exercise()
        self.assertEqual(result['status'],'PASS')
        self.assertEqual(result['read_active'],[False])
        self.assertEqual(result['stop_calls'],1)
        self.assertGreaterEqual(result['progress_reads'],2)
        for options,expected in [({'refuse':True},'CheckpointHoldError'),({'wrong_id':True},'Hold'),({'missing_commit':True},'Hold')]:
            result=exercise(**options)
            self.assertEqual(result['status'],expected)
            self.assertEqual(result['read_active'],[False])
        result=exercise(no_progress=True)
        self.assertEqual(result['status'],'Hold')
        self.assertEqual(result['read_active'],[])
        self.assertEqual(result['stop_calls'],0)
        # case3의첫ACK경계는같은query를살려두어야한다.
        result=exercise(handoff=True)
        self.assertEqual(result['status'],'PASS')
        self.assertEqual(result['read_active'],[True])
        self.assertEqual(result['stop_calls'],0)
        self.assertTrue(result['active'])

if __name__=='__main__':unittest.main()
