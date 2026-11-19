#!/usr/bin/env bash
# 비밀값 검사: gitleaks(고정 버전 이미지)로 git 이력 전체와 작업 트리를 검사한다.
# 사용: bash scripts/secret-scan.sh            (이력 + 작업 트리)
#       bash scripts/secret-scan.sh --staged   (커밋 직전 staged 변경만, pre-commit 훅용)
set -euo pipefail
IMAGE="ghcr.io/gitleaks/gitleaks:v8.30.1"
ROOT="$(git rev-parse --show-toplevel)"
run() { docker run --rm -u "$(id -u):$(id -g)" -v "$ROOT:/repo:ro" -w /repo "$IMAGE" "$@" --no-banner --redact; }
if [ "${1:-}" = "--staged" ]; then
  git diff --cached --name-only -z | grep -qz . || exit 0
  TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
  git diff --cached --name-only -z --diff-filter=ACMR | xargs -0 -r -I{} sh -c 'mkdir -p "$1/$(dirname "$2")"; git show ":$2" > "$1/$2"' _ "$TMP" {}
  docker run --rm -u "$(id -u):$(id -g)" -v "$TMP:/scan:ro" "$IMAGE" dir /scan --no-banner --redact
else
  run git /repo
  # 작업 트리(.gitignore 대상 제외)
  TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
  git ls-files -co --exclude-standard -z | xargs -0 -r -I{} sh -c '[ -f "$2" ] && mkdir -p "$1/$(dirname "$2")" && cp "$2" "$1/$2" || true' _ "$TMP" {}
  docker run --rm -u "$(id -u):$(id -g)" -v "$TMP:/scan:ro" "$IMAGE" dir /scan --no-banner --redact
fi
