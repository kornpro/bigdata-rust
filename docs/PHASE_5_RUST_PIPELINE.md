# Rust 스트리밍 파이프라인 실습과 복사 가이드

파트너가 보내는 고객별 거래 파일에서 ID, 고객 키, 최소 화폐 단위 금액을 읽는 사례입니다. 금액 기준을 만족하는 정상 레코드만 보관하고, 잘못된 행은 원본의 줄 번호와 오류 사유로 추적합니다. 집계할 때는 같은 고객의 정규화된 키를 같은 파일로 보냅니다.

## 처리 흐름과 가져갈 파일

| 파일 | 할 일 |
| --- | --- |
| `src/streaming.rs` | `Input`은 BufReader와 제한된 버퍼로 읽습니다. CSV는 따옴표·쉼표·줄바꿈을 포함한 논리 레코드 경계를 유지합니다. NDJSON은 줄 단위입니다. `Record`와 검증 함수가 필드 계약을 정하고, `RecordWriter`가 BufWriter를 통해 씁니다. |
| `src/parallel.rs` | `Pipeline`은 읽기 스레드의 배치를 `sync_channel`로 받습니다. Rayon이 배치 안의 레코드를 검증·변환하고, 소비자는 입력 순서로 정상 행과 실패 행을 각 출력에 보냅니다. |
| `src/error_sink.rs` | 실패의 실제 시작 줄 번호, 이유 코드, 원문 앞부분, 원문 잘림 여부를 NDJSON에 씁니다. |
| `src/partitioning.rs` | 정규화된 키의 FNV-1a 64비트 해시 또는 ID 경계값으로 분할합니다. 분할별 행 수와 금액 합계를 집계합니다. |
| `src/main.rs` | clap 명령, 환경변수, 파일·종료 코드 처리와 실행 시간 요약입니다. |

**백프레셔**는 소비자가 느릴 때 공급자가 추가 데이터를 계속 읽지 않게 하는 방식입니다. 큐가 차면 읽기 스레드가 기다립니다. 메모리에는 소비 중인 배치, 대기 큐, 읽는 중인 배치가 있습니다. 최대 레코드 크기를 넘긴 입력은 다음 레코드 경계까지 버퍼 단위로 건너뛰므로 전체 레코드를 할당할 필요가 없습니다. `batch × (queue + 2) × (max record bytes + 1024)`의 상한은 128MiB입니다. 실제 프로세스 메모리에는 필드 변환, 스레드 스택, 쓰기 버퍼도 포함됩니다. `--queue-capacity 0`이면 생산자와 소비자가 직접 배치를 넘깁니다. [Rust sync_channel](https://doc.rust-lang.org/std/sync/mpsc/fn.sync_channel.html) · [Rayon 인덱스 병렬 반복자](https://docs.rs/rayon/latest/rayon/iter/trait.IndexedParallelIterator.html)

**범위 분할**에서 `--boundaries 10,100`은 `id < 10`, `10 ≤ id < 100`, `100 ≤ id`에 해당합니다. **해시 분할**은 키의 UTF-8 바이트를 FNV-1a로 계산한 뒤 `hash % shards`를 사용합니다. 빈 분할은 manifest에 `file: null`로 표시합니다. `amount_minor_sum`은 64비트를 넘을 수 있어 128비트로 더하고, JSON 숫자 정밀도가 다른 소비자도 읽을 수 있도록 문자열로 기록합니다.

## 실패 한 행을 직접 넣어 보기

```sh
work="$(mktemp -d)"
bin=target/release/bigdata-rust
cat > "$work/source.ndjson" <<'DATA'
{"id":1,"key":" Team ","amount_minor":1500}
{broken}
{"id":3,"key":"Other","amount_minor":2400}
DATA
exit_code=0
"$bin" process --format ndjson --input "$work/source.ndjson" --output-format csv \
  --output "$work/valid.csv" --errors "$work/rejected.ndjson" || exit_code=$?
test "$exit_code" -eq 2
cat "$work/valid.csv" "$work/rejected.ndjson"
```

정상 2행이 저장되고 2번 줄은 `INVALID_JSON`으로 기록됩니다. 입력 거절의 원문은 최대 1,024바이트이며 잘못된 UTF-8은 치환 문자로 표시합니다. 닫히지 않은 CSV 따옴표 뒤의 줄은 같은 논리 레코드에 속할 수 있으므로, 격리 파일의 시작 줄을 기준으로 원본을 확인하세요. 치명적 I/O 오류가 발생하면 출력 일부가 남을 수 있습니다. `process`는 종료 상태와 요약을, `partition`은 종료 상태와 마지막에 생성되는 manifest를 확인한 후 결과를 가져가세요.

## 벤치마크 재현

README의 200만 행 샘플을 만든 뒤 스레드 수만 바꿔 비교합니다.

```sh
target/release/bigdata-rust benchmark --format ndjson --input "$work/events.ndjson" \
  --threads 1 --iterations 3
target/release/bigdata-rust benchmark --format ndjson --input "$work/events.ndjson" \
  --threads 4 --iterations 3
```

`benchmark`는 읽기·파싱·검증·필터·직렬화와 오류 레코드 직렬화를 포함하고 최종 디스크 쓰기는 제외합니다. 같은 파일을 반복해 읽으므로 운영체제 파일 캐시의 영향을 받습니다. 실제 파일 쓰기까지 측정하려면 매번 새 경로로 `process`를 실행하고, macOS에서는 `/usr/bin/time -l`, Linux에서는 GNU time의 `-v`를 앞에 붙여 최대 RSS를 확인합니다.

### 로컬 측정 기록

macOS ARM64에서 Rust 1.100.1 릴리스 바이너리로 114,666,696바이트 NDJSON 파일을 사용했습니다. 표의 단위는 초당 입력 행 수입니다.

| 작업 | 실제 결과 |
| --- | --- |
| NDJSON 벤치마크, 1스레드 | 3회 중앙값 약 543만 행/초 |
| NDJSON 벤치마크, 4스레드 | 3회 중앙값 약 334만 행/초 |
| CSV 벤치마크, 4스레드 | 변환한 100만 행 기준 3회 중앙값 약 264만 행/초 |
| NDJSON → CSV 실파일 변환, 4스레드 | 200만 행 중 100만 행 저장, 100만 행 필터링, 실패 0건. 처리 시간 약 0.47초 |
| 해시 16분할·ID 범위 4분할 | 각각 200만 행을 기록했습니다. 범위별로 정확히 50만 행이었고, 두 방식의 금액 합계는 99,999,000,000으로 일치했습니다. |

실파일 변환을 macOS `/usr/bin/time -l`로 측정한 최대 RSS는 3,391,488바이트(약 3.2MiB)였습니다. 이 입력에서는 1스레드 설정이 더 빨랐습니다. 병렬화할 수 있는 검증 비용과 한 스레드에서 수행하는 쓰기 비용의 비중은 데이터마다 달라집니다. 실제로 쓰는 레코드 크기·변환 비용·디스크에서 다시 비교하세요.

## 새 프로젝트에서 바꿀 점

1. 파일 처리 부분만 쓰려면 `src/lib.rs`와 네 모듈, `Cargo.toml`의 관련 의존성을 가져옵니다. `Pipeline::run`의 두 콜백을 업무 저장 대상과 오류 저장 대상으로 바꿉니다. 별도 CLI가 필요하면 `main.rs`도 가져옵니다.
2. `Record`, CSV 헤더·필드 순서, `validate`, `Filter`를 데이터 계약에 맞춥니다. 중복 ID의 처리 정책이 필요하면 저장 대상에서 고유 키, 업서트 또는 별도 중복 검사를 적용합니다.
3. 기존 파일과 호환해야 하면 해시, 키 정규화, 분할 수를 유지합니다. 범위를 조정할 때는 키 분포와 분할별 데이터 건수를 먼저 확인합니다.
4. 레코드 최대 바이트, 큐, 배치, 작업 스레드 수를 실제 데이터와 CPU에 맞춰 조정합니다. 파싱이 가볍거나 디스크가 느리면 스레드를 더 늘렸을 때의 효과를 다시 측정합니다.
5. 격리 파일의 원문 필드를 고객 데이터 정책에 따라 잘라내거나 마스킹하세요. 중단 후 재시작이나 여러 출력의 원자적 공개가 필요하면 작업 단위 임시 위치와 커밋 규칙을 추가합니다.

### 기존 Rust 서비스에서 호출하는 예제

운영 CLI를 새로 만들 필요가 없으면 아래처럼 저장소 진입점에서 호출합니다. `write`와 `reject` 콜백이 소스와 저장 대상을 연결합니다.

```rust
use bigdata_rust::{
    error_sink::ErrorSink,
    parallel::{Counts, Options, Pipeline},
    streaming::{Filter, Format, RecordWriter},
};
use std::{fs::File, io};

fn convert(input: File, output: File, quarantine: File) -> io::Result<Counts> {
    let pipeline = Pipeline::new(Options {
        threads: 2,
        batch_size: 512,
        queue_capacity: 2,
        max_record_bytes: 16_384,
    })?;
    let mut csv = RecordWriter::new(output, Format::Csv)?;
    let mut errors = ErrorSink::new(quarantine);
    let counts = pipeline.run(
        input,
        Format::Ndjson,
        &Filter::default(),
        |row| csv.write(row),
        |row| errors.write(row),
    )?;
    csv.flush()?;
    errors.flush()?;
    Ok(counts)
}
```
