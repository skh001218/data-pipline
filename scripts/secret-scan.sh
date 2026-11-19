#!/usr/bin/env bash
# 비밀값 검사: gitleaks(태그+다이제스트 고정 이미지)로 검사한다.
# 사용: bash scripts/secret-scan.sh            (git 이력 전체 + 작업 트리, .gitignore 대상 제외)
#       bash scripts/secret-scan.sh --staged   (커밋 직전 staged 변경, pre-commit 훅용)
# 종료 코드: 0 누출 없음(또는 staged 변경 없음) / 1 누출 발견 / 그 밖 실행 오류.
# 실행 오류는 절대 "통과"로 처리하지 않는다.
set -euo pipefail
IMAGE="ghcr.io/gitleaks/gitleaks:v8.30.1@sha256:c00b6bd0aeb3071cbcb79009cb16a60dd9e0a7c60e2be9ab65d25e6bc8abbb7f"
ROOT="$(git rev-parse --show-toplevel)"
gl() { docker run --rm -u "$(id -u):$(id -g)" "$@"; }

if [ "${1:-}" = "--staged" ]; then
  # 변경 유무는 종료 코드로 판단한다: 0 없음, 1 있음, 그 밖 오류.
  set +e
  git -C "$ROOT" diff --cached --quiet
  rc=$?
  set -e
  case "$rc" in
    0) echo "secret-scan: staged 변경 없음"; exit 0 ;;
    1) ;;
    *) echo "secret-scan: git diff 실패(rc=$rc)" >&2; exit 2 ;;
  esac
  # gitleaks 의 staged 모드가 git diff --cached 를 직접 읽는다(파일 수와 무관).
  gl -v "$ROOT:/repo:ro" -w /repo "$IMAGE" git --pre-commit --staged --no-banner --redact /repo
  exit $?
fi

[ $# -eq 0 ] || { echo "알 수 없는 인자: $*" >&2; exit 2; }

echo "== git 이력"
gl -v "$ROOT:/repo:ro" -w /repo "$IMAGE" git --no-banner --redact /repo

echo "== 작업 트리 (.gitignore 대상 제외)"
TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
LIST="$(mktemp)"; trap 'rm -rf "$TMP" "$LIST"' EXIT
# 파일 목록을 먼저 만들고 종료 코드를 직접 확인한다(process substitution 은 실패가 전달되지 않음).
if ! git -C "$ROOT" ls-files -co --exclude-standard -z > "$LIST"; then
  echo "secret-scan: 작업 트리 파일 목록 생성 실패" >&2
  exit 2
fi
copied=0
while IFS= read -r -d '' f; do
  if [ ! -e "$ROOT/$f" ] && [ ! -L "$ROOT/$f" ]; then
    continue  # 작업 트리에서 지운(아직 커밋 안 한) 추적 파일: 검사할 내용 없음
  fi
  mkdir -p "$TMP/$(dirname "$f")"
  cp -P "$ROOT/$f" "$TMP/$f"   # 복사 실패는 set -e 로 즉시 실패
  copied=$((copied + 1))
done < "$LIST"
echo "작업 트리 파일 ${copied}개 복사"
gl -v "$TMP:/scan:ro" "$IMAGE" dir /scan --no-banner --redact
