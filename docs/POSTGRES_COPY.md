# PostgreSQL COPY 적재와 Java·Rust 비교

업무 파일을 매일 적재하는 경우입니다. 배치 도중 DB에 오류가 나더라도 이미 저장한 청크를 보존하고, 같은 입력을 재실행하면 누락된 청크를 채울 수 있습니다.

## 적재 흐름

1. `parallel.rs`가 제한된 큐로 입력 배치를 받아 Rayon에서 디코딩합니다. `streaming.rs`가 CSV 또는 NDJSON 레코드의 경계를 처리합니다.
2. `postgres_sink.rs`가 한 청크를 세션 전용 임시 테이블에 `COPY FROM STDIN`으로 전송합니다. `DISTINCT ON (id) … ORDER BY id, ordinal`이 청크 내 첫 행을 고릅니다.
3. 기본 키와 `ON CONFLICT (id) DO NOTHING`으로 이미 저장된 ID를 건너뜁니다. COPY와 INSERT를 같은 트랜잭션에서 커밋한 뒤 입력 오류는 격리 파일에 기록합니다.
4. 잠금 제한·데드락·직렬화 실패에 해당하는 **커밋 전** SQL 오류는 롤백이 성공하면 제한 횟수까지 재시도합니다. 제약 오류나 커밋 응답 유실은 작업을 중단하고 같은 입력을 다시 실행하도록 합니다. 결과가 모호한 커밋에서 실제로 저장된 행도 기본 키로 걸러집니다. [PostgreSQL COPY](https://www.postgresql.org/docs/18/sql-copy.html) · [Rust PostgreSQL 클라이언트](https://docs.rs/postgres/latest/postgres/struct.Client.html)

| 스키마 | 입력 형식 |
| --- | --- |
| 기본 `--input-schema rust` | `id,key,amount_minor`. Rust 샘플의 양의 정수 ID와 최소 단위 금액 중 PostgreSQL `bigint` 범위에 들어가는 값을 적재합니다. |
| `--input-schema java` | `id,key,amount`. Java 생성기의 문자열 ID와 십진 금액을 직접 받습니다. 금액은 일반 십진 표기로 정수부 최대 16자리와 소수부 최대 2자리를 받아 부동소수점 변환 없이 최소 단위 정수로 저장합니다. |

DB 파티션 산식은 Java와 동일한 UTF-16 문자열 해시와 양수 나머지를 사용합니다. 파일 분할용 `partition` 명령의 해시 규약은 별개입니다. 같은 테이블의 파티션 수는 유지하며, 여러 로더가 동시에 같은 ID를 쓰면 먼저 커밋된 값이 남습니다.

## 실패와 재실행 검증

README에 따라 전용 실습 DB를 켜고 아래 명령을 실행합니다. 테스트 계정은 임시 스키마를 만들 수 있어야 합니다.

```sh
export BIGDATA_TEST_PG_DSN="$BIGDATA_PG_DSN"
cargo test --locked --test postgres -- --ignored
```

통합 테스트는 청크 안과 서로 다른 청크에 중복 ID를 넣고 첫 값을 확인합니다. 이어 두 번째 청크의 한 행에 DB 제약 실패를 일으켜 청크 전체가 롤백되고 첫 청크의 두 행은 유지되는지 확인합니다. 제약을 제거하고 원본 파일을 다시 실행하면 기존 두 행은 중복으로 집계되고 누락된 두 행이 적재됩니다. 재실행마다 **새 격리 파일 경로**를 사용합니다. 기존 결과와 감사용 원본을 보존할 수 있습니다.

## 동일 조건으로 다시 측정하기

비교에 사용할 Java JAR은 독립 Java 저장소의 `./gradlew :bootJar`로 빌드합니다. Rust 저장소에서는 릴리스 빌드 후 아래 스크립트를 실행합니다. Git 저장소가 서로의 소스나 빌드에 의존하지 않습니다.

```sh
cargo build --release --locked
work="$(mktemp -d)"
scripts/compare-postgres.sh /path/to/bigdata-java-0.1.0-SNAPSHOT.jar "$work/run"
```

스크립트는 Compose의 PostgreSQL 18.1에서 실행별로 새 스키마를 만들고, Java 생성기로 만든 **동일한 50만 행 NDJSON 파일**을 번갈아 세 번씩 읽습니다. 동일한 인덱스·청크 5,000·파티션 8·레코드 한도 1,024바이트·커밋당 한 연결을 사용합니다. Java의 가상 스레드 작업 한도와 Rust의 Rayon 스레드 수를 각각 4로 고정했습니다. Java는 `-Xmx64m`, Rust는 대기 큐 용량 0으로 실행합니다. 두 런타임의 메모리 제한 방식 자체는 다릅니다.

`time -l` 또는 GNU `time -v`로 **프로세스 전체 최대 RSS와 시작 시간을 포함한 처리량**을 기록합니다. DB 컨테이너의 메모리는 제외됩니다. 입력 파일은 반복 측정 중 OS 캐시에 있을 수 있습니다. SQL로 매 회차 두 테이블의 모든 행을 비교합니다. 비교용 스키마 이름은 보고서에 표시하며, 실습이 끝난 뒤 필요에 따라 정리합니다.

### 측정 결과

macOS ARM64에서 Java 21.0.13.1과 Rust 1.100.1 릴리스로 30,278,895바이트 입력을 처리했습니다. 아래 수치는 세 실행의 중앙값입니다.

| 실행 | 전체 경과 시간 | 전체 처리량 | 프로세스 최대 RSS |
| --- | ---: | ---: | ---: |
| Java | 7.16초 | 69,832행/초 | 168.2MiB |
| Rust | 4.83초 | 103,520행/초 | 16.5MiB |

세 회차 모두 두 테이블에 50만 행이 있었고 내용 차이는 0건이었습니다. Java가 채운 테이블에 Rust로 같은 파일을 다시 적재하자 **신규 0건, 중복 50만 건**이었습니다. 이 결과는 위 입력과 로컬 환경의 측정치입니다.

## 다른 Rust 서비스로 복사

- `db/schema.sql`을 대상 스키마에 마이그레이션합니다. 앱 계정에 스키마 사용·해당 테이블 읽기/쓰기·임시 테이블 권한을 부여합니다.
- 기존 Rust 파이프라인에 `postgres_sink.rs`의 스테이징·COPY·병합을 가져갑니다. `Pipeline::run`은 파일용, `postgres_sink::load`는 DB 청크용입니다. 이 저장소를 통째로 복사하면 `cargo build --release --locked`로 실행 파일을 만들 수 있습니다.
- 연결 문자열은 환경이나 비밀 저장소로 전달합니다. 로컬 실습은 `sslmode=disable`을 사용합니다. 원격 DB는 `sslmode=require`와 신뢰할 수 있는 서버 인증서를 설정합니다. 같은 세션의 임시 테이블을 재사용하므로 DB 프록시를 쓰면 세션 모드가 필요합니다.
- 업무 필드와 중복 키를 바꿀 때 COPY 열, 병합 SQL과 고유 제약을 함께 바꿉니다. 파일에는 입력 오류만 격리하며 저장소 오류는 작업 실패로 올립니다. 파일 격리와 DB 커밋은 별개이므로 장애 뒤 원본에서 격리 파일을 재생성할 수 있게 보관합니다.
