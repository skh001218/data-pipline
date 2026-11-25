"""실 observer의 중첩 parser 본문을 그대로 추출하는 최소 두 회귀 사례다."""
import ast
import copy
from pathlib import Path
import unittest


CONTROLLER = Path(__file__).resolve().parents[1] / 'scripts/run_stage3_scheduler_012.py'
UNIT = 'elp-stage3-local-ui-001.scope'


class FakeProcess:
    """cgroup 파일의 read_text만 제공하며 UID·실 프로세스에는 접근하지 않는다."""

    def __init__(self, raw):
        self.raw = raw
        self.reads = 0

    def __truediv__(self, name):
        if name != 'cgroup':
            raise AssertionError('cgroup 외 파일 접근 금지')
        return self

    def read_text(self):
        self.reads += 1
        return self.raw


def extract_member_path():
    """실 함수 AST를 변경 없이 최상위로 옮기고 원 closure의 unit 리터럴만 주입한다."""
    tree = ast.parse(CONTROLLER.read_text(), filename=str(CONTROLLER))
    observers = [node for node in tree.body
                 if isinstance(node, ast.FunctionDef) and node.name == 'observe_retained_service']
    if len(observers) != 1:
        raise AssertionError('실 observer가 정확히 하나 있어야 한다')
    members = [node for node in ast.walk(observers[0])
               if isinstance(node, ast.FunctionDef) and node.name == 'member_path']
    if len(members) != 1:
        raise AssertionError('실 member_path가 정확히 하나 있어야 한다')
    original = members[0]
    extracted = copy.deepcopy(original)
    if ast.dump(extracted, include_attributes=False) != ast.dump(original, include_attributes=False):
        raise AssertionError('추출한 실제 함수 본문 변경 금지')
    module = ast.Module(body=[extracted], type_ignores=[])
    namespace = {'Path': Path, 'unit': UNIT}
    exec(compile(ast.fix_missing_locations(module), str(CONTROLLER), 'exec'), namespace)
    return namespace['member_path']


class RetainedCgroupMembershipTests(unittest.TestCase):
    def test_unrelated_wsl_root_namespace_returns_without_hold(self):
        """타깃 unit component가 없는 WSL root 경로는 전체 관측을 막지 않아야 한다."""
        member_path = extract_member_path()
        process = FakeProcess('0::/../..\n')
        path = member_path(process)
        self.assertNotIn(UNIT, path.split('/'))
        self.assertEqual(process.reads, 1)

    def test_target_unit_with_parent_component_remains_rejected(self):
        """타깃 unit component가 있으면 비정규 부모 경로를 계속 거부해야 한다."""
        member_path = extract_member_path()
        process = FakeProcess('0::/../elp-stage3-local-ui-001.scope\n')
        with self.assertRaises(ValueError):
            member_path(process)
        self.assertEqual(process.reads, 1)


if __name__ == '__main__':
    unittest.main(verbosity=2)
