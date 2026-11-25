"""실제 prepare_check의 cluster-id 인자 검사를 합성 값만으로 확인한다."""
import ast
import copy
from pathlib import Path
import re
import unittest

class ClusterIdBoundary(unittest.TestCase):
    def test_bound_separate_cli_value_is_safe_or_refused(self):
        # 전체 준비/엔진을 실행하지 않고 해당 순수 guard AST만 실행한다.
        source=Path(__file__).resolve().parents[1]/'scripts/run_s5_stream_recovery_001.py'
        tree=ast.parse(source.read_text())
        definition=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='prepare_check')
        statements=[copy.deepcopy(n) for n in definition.body if isinstance(n,ast.Expr)
            and isinstance(n.value,ast.Call) and any(isinstance(a,ast.Constant)
            and a.value in ('three new Kafka cluster ids required','cluster id unsafe for bound CLI argument')
            for a in n.value.args)]
        self.assertEqual(len(statements),2)
        def require(condition,reason):
            if not condition:raise ValueError(reason)
        code=compile(ast.fix_missing_locations(ast.Module(body=statements,type_ignores=[])),
                     '<actual-prepare-cluster-guards>','exec')
        good={'1':'A'*22,'2':'B'*22,'3':'C'*22}
        exec(code,{'packet':{'cluster_ids':good},'re':re,'require':require})
        bad=dict(good,**{'3':'-'+'C'*21})
        with self.assertRaisesRegex(ValueError,'cluster id unsafe for bound CLI argument'):
            exec(code,{'packet':{'cluster_ids':bad},'re':re,'require':require})
        self.assertEqual(bad['3'],'-'+'C'*21)  # 실패 토큰을 수선하거나 정규화하지 않는다.

if __name__=='__main__':unittest.main()
