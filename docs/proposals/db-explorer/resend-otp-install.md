# DB Explorer 스테이지 Resend OTP 운영 절차

## 1. 발송 도메인과 사용량 확인

DB Explorer는 `POST https://api.resend.com/emails`에 Bearer 인증으로 OTP 메일을 한 명에게 발송합니다. 전용 발송 도메인은 `otp.star-brilliant.com`, 발신 주소는 `noreply@otp.star-brilliant.com`을 권장합니다. [Resend Send Email API](https://resend.com/docs/api-reference/emails/send-email)

1. Resend의 **Domains**에서 `otp.star-brilliant.com`을 추가합니다. 도메인 상세의 **Sending** 섹션에 표시된 발송용 `MX`, SPF용 `TXT`, DKIM용 `TXT` 세 레코드를 확인합니다.
2. Cloudflare의 `star-brilliant.com` 영역에서 **DNS → Records → Add record**로 위 세 레코드의 이름과 값을 복사합니다. `MX`의 대상과 우선순위도 Resend에 표시된 값으로 입력합니다. 영역 기준 상대 이름은 예를 들어 `send.otp`와 `resend._domainkey.otp`입니다. 실제 이름은 Resend 화면을 기준으로 하고, 저장 후 최종 이름에 `star-brilliant.com`이 한 번만 붙었는지 확인합니다. 루트(`@`) DNS와 기존 Cloudflare Access 설정은 그대로 유지합니다. Resend의 **Receiving**은 꺼 둔 상태로 유지하고 수신용 `MX`는 추가하지 않습니다.
3. Resend에서 **Verify DNS Records**를 눌러 도메인이 `Verified`가 될 때까지 기다립니다. [Resend의 Cloudflare DNS 가이드](https://resend.com/docs/guides/dns/cloudflare), [Cloudflare DNS 레코드 관리](https://developers.cloudflare.com/dns/manage-dns-records/how-to/create-dns-records/)

Resend Free의 트랜잭션 메일 한도는 **하루 100통, 월 3,000통**입니다. 일일 한도는 UTC 자정(한국 시간 오전 9시)에 초기화됩니다. 같은 Resend 팀의 도메인과 키가 이 한도를 공유하며, 팀에서 수신 기능을 따로 사용 중이면 해당 수신 메일도 합산됩니다. 현재 팀 사용량과 잔여량은 미확인 상태이므로 첫 발송 전에 운영자가 해당 팀의 **Usage** 화면에서 확인합니다. [Resend 계정 한도](https://resend.com/docs/knowledge-base/account-quotas-and-limits), [Resend 팀 내 도메인별 한도 공유](https://resend.com/changelog/three-domains-on-the-free-tier)

## 2. 발송 전용 키를 비공개로 저장

Resend **API Keys → Create API Key**에서 권한은 **Sending access** (`sending_access`), 허용 도메인은 **`otp.star-brilliant.com` 하나**로 지정합니다. [Resend API 키 권한 및 도메인 제한](https://resend.com/changelog/new-api-key-permissions), [Resend API 키 생성](https://resend.com/docs/api-reference/api-keys/create-api-key)

키 소유자가 스테이지 호스트의 비공개 Bash 터미널에서 아래 블록을 실행하고, 입력 프롬프트가 뜨면 키를 직접 입력한 뒤 Enter를 누릅니다. 키는 화면에 표시되지 않습니다. 화면 공유와 터미널·`sudo` 입출력 기록이 없는 승인된 세션을 사용합니다. 채팅, 설치 JSON, 명령줄 인수, 환경 변수, 셸 히스토리, 로그에 키를 복사하지 않습니다.

```bash
(
  set +x
  set -euo pipefail
  export LC_ALL=C
  unset dbx_resend_key
  key_file='/home/skh/.hermes/profiles/dev-runner/workspace/dbx-retail-stage/mail/resend-api-key'

  sudo -v
  IFS= read -r -s -p 'Resend API 키 입력: ' dbx_resend_key </dev/tty
  printf '\n' >&2
  if [[ ! $dbx_resend_key =~ ^re_[[:graph:]]+$ ]]; then
    printf '%s\n' '키 형식을 확인하세요.' >&2
    exit 1
  fi

  builtin printf '%s\n' "$dbx_resend_key" | sudo -n -- bash -c '
    set -euo pipefail
    umask 077
    key_file=$1
    key_dir=${key_file%/*}
    test ! -L "$key_dir"
    if [[ ! -d $key_dir ]]; then
      install -d -o 0 -g 10001 -m 0750 -- "$key_dir"
    fi
    tmp=$(mktemp -- "$key_dir/.resend-api-key.XXXXXXXX")
    trap '\''rm -f -- "$tmp"'\'' EXIT
    cat > "$tmp"
    test -s "$tmp"
    chown 10001:10001 -- "$tmp"
    chmod 0600 -- "$tmp"
    mv -fT -- "$tmp" "$key_file"
  ' bash "$key_file"
  unset dbx_resend_key
  sudo -n -- stat -c '%u:%g %a %n' -- "$key_file"
)
```

마지막 줄의 출력이 `10001:10001 600`과 위 파일 경로인지 확인합니다. `sudo`로 실행한 저장 명령은 표준 입력을 같은 디렉터리의 임시 파일에 기록하고, 소유권과 권한을 지정한 후 파일 이름을 원자적으로 교체합니다. `DB_EXPLORER_MAIL_SECRET_DIR`에는 호스트 경로 `/home/skh/.hermes/profiles/dev-runner/workspace/dbx-retail-stage/mail`을 지정합니다. Compose는 이 디렉터리를 읽기 전용으로 마운트하며, 컨테이너의 `10001:10001` 프로세스는 `/mail-secrets/resend-api-key`를 읽을 수 있어야 합니다.

## 3. 설치 설정과 고정 IP 확인

`DB_EXPLORER_CONFIG_FILE`이 가리키는 기존 `install.json`에 아래 최상위 항목을 반영합니다. `admin_email`에는 첫 OTP를 직접 받을 소유자의 실제 이메일을 사용하고, 기존 `connections`와 나머지 설치 항목은 유지합니다.

```json
{
  "admin_email": "owner@example.invalid",
  "approved_user_emails": [],
  "mail": {
    "provider": "resend",
    "from_email": "noreply@otp.star-brilliant.com",
    "resend_api_key_file": "/mail-secrets/resend-api-key"
  }
}
```

DB Explorer에서 `mail.provider`가 `resend`이면 `approved_user_emails` 배열을 반드시 명시합니다. 이 배열은 일반 이용자 허용 목록입니다. 첫 소유자 OTP에는 `[]`를 사용하고, 별도로 관리하는 `admin_email`은 배열에 넣지 않습니다. 일반 이용자를 추가할 때는 설치 설정에 해당 이메일을 승인한 뒤 관리자 UI의 **이용자 관리 → 추가 → 적용**에서 허용 목록에 있는 주소만 등록합니다. 목록에 올리는 것만으로 계정이 등록되지는 않습니다.

스테이지 운영 환경에서 신뢰하는 DNS 리졸버로 `api.resend.com`을 확인합니다. egress 서비스에서 도달 가능한 숫자 IP 한 개를 골라 `DB_EXPLORER_PINS_FILE`이 가리키는 `pins.json`의 `mail` 값에 고정하고 기존 `db-<id>` 항목은 유지합니다. 스테이지 egress가 IPv4만 지원하면 `A` 응답을 사용합니다. 최종 스테이지 구성에서 egress 서비스가 해당 IP의 TCP `443`에 도달할 수 있어야 합니다. Explorer는 `mail.sock`을 사용하고 TLS 검증과 SNI에 `api.resend.com`을 사용합니다. 핀이 바뀌거나 접속이 실패하면 신뢰하는 DNS와 경로를 다시 확인합니다. 릴레이에 DNS 재조회나 우회 경로는 없습니다. [DB Explorer egress 릴레이](../../../db_explorer/network/README.md)

## 4. 소유자 OTP 1회 검증

도메인이 `Verified`이고, 스테이지에 위 설정과 키가 반영되어 있으며, egress 릴레이와 Resend 잔여량을 확인한 뒤 진행합니다. 소유자만 스테이지 로그인 화면에서 `admin_email`을 입력하고 **인증 번호 받기**를 한 번 누릅니다. 소유자 메일함에서 발신자가 `noreply@otp.star-brilliant.com`인지 확인하고, 받은 코드로 **로그인**하여 관리자 화면이 열리는지 확인합니다. 검증 기록에는 시각과 수신·로그인 결과만 남깁니다. 수신에 실패하면 추가 요청 전에 도메인 상태, 키 권한과 파일 메타데이터, 릴레이 경로, Resend 사용량과 발송 상태를 확인합니다.

OTP는 발급 후 **10분** 동안 유효하고, 코드 입력에 **5회** 실패하면 무효가 됩니다. 재요청 대기 시간은 **60초**입니다. 발송 요청 한도는 최근 1시간 기준 **계정 이메일당 5회**, **IP 프리픽스당 30회**입니다. [DB Explorer 인증 규칙](../../../src/db_explorer/auth.py)
