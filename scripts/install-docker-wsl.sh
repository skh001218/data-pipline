#!/usr/bin/env bash
# WSL(Ubuntu) 안에 Docker Engine을 공식 Docker 저장소에서 설치한다.
# 실행: sudo bash scripts/install-docker-wsl.sh
set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
  echo "sudo로 실행해 주세요: sudo bash $0" >&2
  exit 1
fi
TARGET_USER="${SUDO_USER:-}"
if [ -z "$TARGET_USER" ] || [ "$TARGET_USER" = "root" ]; then
  echo "일반 사용자 계정에서 sudo로 실행해 주세요." >&2
  exit 1
fi

. /etc/os-release
echo "== OS: $PRETTY_NAME ($VERSION_CODENAME)"

echo "== 1/5 충돌 가능한 기존 패키지 제거(설치돼 있을 때만)"
for p in docker.io docker-doc docker-compose docker-compose-v2 podman-docker containerd runc; do
  if dpkg -s "$p" >/dev/null 2>&1; then apt-get remove -y "$p"; fi
done

echo "== 2/5 Docker 공식 GPG 키와 저장소 등록"
apt-get update
apt-get install -y ca-certificates curl
install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
chmod a+r /etc/apt/keyrings/docker.asc
cat > /etc/apt/sources.list.d/docker.sources <<EOF
Types: deb
URIs: https://download.docker.com/linux/ubuntu
Suites: ${VERSION_CODENAME}
Components: stable
Architectures: $(dpkg --print-architecture)
Signed-By: /etc/apt/keyrings/docker.asc
EOF

echo "== 3/5 Docker Engine, CLI, containerd, Buildx, Compose 플러그인 설치"
apt-get update
apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin

echo "== 4/5 서비스 시작(부팅 시 자동 시작)"
systemctl enable --now docker.service containerd.service

echo "== 5/5 ${TARGET_USER} 를 docker 그룹에 추가(sudo 없이 docker 사용)"
usermod -aG docker "$TARGET_USER"

echo
docker --version
docker compose version
echo
echo "완료. 그룹 변경을 적용하려면 WSL을 다시 시작하세요:"
echo "  Windows PowerShell에서: wsl --shutdown  → 터미널 다시 열기"
