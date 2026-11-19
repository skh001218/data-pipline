#!/usr/bin/env bash
# 커밋 전 비밀값 검사 훅 설치
set -euo pipefail
ROOT="$(git rev-parse --show-toplevel)"
cat > "$ROOT/.git/hooks/pre-commit" <<'HOOK'
#!/usr/bin/env bash
exec bash "$(git rev-parse --show-toplevel)/scripts/secret-scan.sh" --staged
HOOK
chmod +x "$ROOT/.git/hooks/pre-commit"
echo "pre-commit 훅 설치 완료"
