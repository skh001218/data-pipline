"""실제 observe_until AST의 관측 시점만 합성 외부 경계로 확인한다. Native 시험이 아니다."""
import ast
import copy
from pathlib import Path
import types
import unittest

SOURCE=Path(__file__).resolve().parents[1]/'scripts/run_s5_stream_recovery_001.py'
class CheckpointHoldError(ValueError):pass
class Query:
    def __init__(self,normal):self.normal=normal;self.calls=0;self.failed=False
    @property
    def isActive(self):return not self.failed
    @property
    def lastProgress(self):return types.SimpleNamespace(batchId=0)
    def exception(self):
        self.calls+=1
        if not self.normal and self.calls>=2:
            self.failed=True
            return RuntimeError('S5_RECOVERY_PLANNED_1_0')
        return None

def exercise(*,normal=False,refuse_final=False):
    tree=ast.parse(SOURCE.read_text());fn=next(n for n in ast.walk(tree) if isinstance(n,ast.FunctionDef) and n.name=='observe_until')
    definitions=[copy.deepcopy(n) for n in tree.body if isinstance(n,ast.ClassDef) and n.name=='Hold']
    definitions += [copy.deepcopy(n) for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='require']
    definitions.append(copy.deepcopy(fn))
    query=Query(normal);reads=[];writes=[];original=CheckpointHoldError('synthetic unsupported checkpoint entry')
    def physical(case):
        reads.append(query.failed)
        if (not normal and not query.failed) or refuse_final:raise original
        return {'logs':{'commits':{'0':'synthetic committed metadata'}}}
    provider=types.SimpleNamespace(monotonic=lambda:0,sleep=lambda delay:None,
        physical_checkpoint=physical,write_error=lambda path,value:writes.append(path))
    state={'progress':[{'status':'finalized','next_offset':2}],
        'batch_ledger':[{'empty':False,'hi':1,'batch_id':0}]}
    namespace={'p':provider,'query':query,'paths':{'error':'<synthetic-memory>'},
        'fault':[{'batch_id':0}],'case':{'fault_point':1},'snapshot':lambda:state,
        'deadline':60,'_checkpoint_has':lambda physical,kind,batch:True}
    exec(compile(ast.fix_missing_locations(ast.Module(body=definitions,type_ignores=[])),
                 '<actual-observe-until-AST>','exec'),namespace)
    try:
        namespace['observe_until'](target=2 if normal else None,expected_fault=not normal)
        return {'status':'RETURNED','physical_failure_states':reads,'error_writes':len(writes)}
    except CheckpointHoldError as error:
        return {'status':'CHECKPOINT_HOLD','same_exception':error is original,
                'physical_failure_states':reads}

class ObservationBoundary(unittest.TestCase):
    def test_actual_loop_defers_unneeded_read_and_keeps_final_guards(self):
        fault=exercise()
        self.assertEqual(fault,{'status':'RETURNED','physical_failure_states':[True],'error_writes':1})
        refused=exercise(refuse_final=True)
        self.assertEqual(refused,{'status':'CHECKPOINT_HOLD','same_exception':True,'physical_failure_states':[True]})
        normal=exercise(normal=True)
        # 최종물리검사는stop뒤caller에서검증한다. 별도실caller시험이정상/거부를담당한다.
        self.assertEqual(normal,{'status':'RETURNED','physical_failure_states':[],'error_writes':0})

if __name__=='__main__':unittest.main()
