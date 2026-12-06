# Rust 대용량 처리 스타터 · Phase 5

CSV와 NDJSON 파일을 생성하고, 스트리밍으로 읽어 검증·필터링·변환합니다. 작업자가 뒤처질 때는 제한된 큐에서 읽기를 멈춥니다. 결과를 키 해시 또는 ID 범위로 분할하고, 실패 레코드는 줄 번호와 함께 별도 NDJSON에 기록합니다.

Rust stable과 Cargo로 이 저장소만 복사해 실행할 수 있습니다. [스타터 킷 명세 v2.1](https://github.com/kornpro/backend-spring/blob/main/docs/STARTER_KIT_SPEC.md)

## 빌드와 샘플 실행

```sh
cargo test --locked
cargo build --release --locked
work="$(mktemp -d)"
bin=target/release/bigdata-rust

"$bin" generate --format ndjson --count 2000000 --output "$work/events.ndjson"
"$bin" process --format ndjson --input "$work/events.ndjson" --output-format csv \
  --output "$work/events.csv" --errors "$work/errors.ndjson" --min-amount 50000
"$bin" partition --format ndjson --input "$work/events.ndjson" \
  --output-dir "$work/by-key" --shards 16
"$bin" partition --format ndjson --input "$work/events.ndjson" \
  --output-dir "$work/by-id" --boundaries 500001,1000001,1500001
"$bin" benchmark --format ndjson --input "$work/events.ndjson" --threads 4 --iterations 3
```

| 명령 | 결과 |
| --- | --- |
| `generate` | ID, 고객 키, 금액으로 구성한 반복 가능한 입력 생성 |
| `process` | 형식 유지 또는 CSV↔NDJSON 변환, `--min-amount`와 `--key-prefix` 필터, 격리 파일과 처리 요약 |
| `partition` | `--shards`로 키 해시 분할 또는 `--boundaries`로 ID 범위 분할. 폴더에 분할 파일, `errors.ndjson`, `manifest.json` 생성 |
| `load-postgres` | PostgreSQL COPY 청크 적재, ID 중복 건너뛰기, 격리 파일 |
| `benchmark` | 실제 파싱·필터·직렬화 후 출력을 버림. 반복별 행/초와 중앙값을 JSON으로 출력 |

입력은 UTF-8입니다. CSV 헤더는 `id,key,amount_minor`이고 NDJSON은 동일한 필드를 가진 JSON 객체를 줄마다 하나씩 사용합니다. 키의 앞뒤 공백을 제거하고 영문 대문자를 소문자로 바꿉니다. 파일은 새 경로에 출력하며 분할 폴더도 새 경로를 지정합니다.

`.env.example`을 `.env`로 복사한 뒤 POSIX 셸에서 `set -a; . ./.env; set +a`로 읽으면 기본값을 바꿀 수 있습니다. CLI 옵션이 우선합니다.

| 옵션 | 환경변수 | 기본값 |
| --- | --- | --- |
| `--threads` | `BIGDATA_THREADS` | 사용 가능한 CPU 수, 최대 8 |
| `--batch-size` | `BIGDATA_BATCH_SIZE` | 512행 |
| `--queue-capacity` | `BIGDATA_QUEUE_CAPACITY` | 2배치 |
| `--max-record-bytes` | `BIGDATA_MAX_RECORD_BYTES` | 16,384바이트 |

종료 코드 **0**은 정상 완료, **2**는 실패 행이 있어 격리 후 완료, **1**은 파일·헤더·설정 등 실행 실패, **64**는 CLI 인자 형식 오류입니다. `benchmark`에도 실패 건수와 종료 코드가 반영됩니다.

[코드 흐름, 실패 행 실습, 벤치마크 재현, 복사 체크리스트](docs/PHASE_5_RUST_PIPELINE.md)

## PostgreSQL에 적재

`.env.example`을 `.env`에 복사해 로컬 DB 비밀번호를 바꾸고, 셸에 불러온 뒤 실행합니다.

```sh
set -a
. ./.env
set +a
docker compose up -d --wait
mkdir -p work
bin=target/release/bigdata-rust
"$bin" generate --format ndjson --count 100000 --output work/pg-events.ndjson
"$bin" load-postgres --format ndjson --input work/pg-events.ndjson --errors work/pg-errors.ndjson
"$bin" load-postgres --format ndjson --input work/pg-events.ndjson --errors work/pg-replay.ndjson
```

첫 실행은 새 ID를 적재하고, 같은 DB에서 다시 돌리면 기존 ID를 중복으로 집계합니다. Java 스타터에서 생성한 입력은 `--input-schema java`로 읽을 수 있습니다. [PostgreSQL 실행·복구·Java 비교·복사 가이드](docs/POSTGRES_COPY.md)
