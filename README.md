# 지주사 보유지분가치 대시보드 (holding_value)

지주회사의 **상장 자회사 보유지분가치 ÷ 자사 조정시가총액** 비율을 추적하는 정적 대시보드.
GitHub Actions가 데이터를 수집해 저장소에 커밋하고, GitHub Pages가 그대로 서빙한다
(서버리스, 빌드 도구 없음). 자매 프로젝트: [common_preferred_spread](https://github.com/ducklove/common_preferred_spread)
— 우선주 괴리율 대시보드로 같은 아키텍처를 공유한다.

## 아키텍처

```
Yahoo Finance ─┐
KIS Open API ──┤   fetch_data.py    (일 1회, KST 05:00)  →  data.js     (전체 히스토리)
KIS 프록시 ────┼─→ fetch_current.py (주중 10분 간격)      →  current.json
내부 가격 API ─┘   build_holdings_api.py (config push 시) →  api/holdings.json
                          │ git commit/push (저장소 = DB)
                          ▼
            GitHub Pages → index.html (대시보드) / admin.html (종목 관리)
```

| 파일 | 역할 |
|---|---|
| `config.json` | 종목 정의 (admin.html에서 관리). pair별 선택 필드 `validFrom` 지원 |
| `share_history.json` | 보유종목별 공시 기말 수량과 조정주식수 이력. 결산일·공시 원문을 함께 기록 |
| `fetch_share_history.py` / `data/disclosed_holdings.json` | 전 종목의 결산일별 보유수량을 수집하고 검증 결과와 원문 링크를 저장 |
| `fundamentals_overrides.json` | 타법인 출자현황 자동 매칭 예외만 손으로 고정 (admin.html이 덮어쓰는 config.json과 분리) |
| `fetch_fundamentals.py` | OpenDART에서 별도 자본총계·자회사 지분 장부가액 수집 (주 1회) |
| `fetch_data.py` | 일별 히스토리 파이프라인 (증분 병합, 주간 다운샘플, 품질 가드) |
| `fetch_current.py` | 장중 스냅샷 (세션 인지 보존, KIS → KIS 프록시 → yfinance 폴백) |
| `pipeline/` | 순수 로직 패키지 (stdlib 전용) — fetch_*.py가 재수출 |
| `price_api.py` | 내부 가격 API 어댑터 (LAN 전용 — CI에서는 자동 스킵) |
| `build_holdings_api.py` | `api/holdings.json` 생성 (config.json push 시 워크플로우가 실행) |
| `js/` | 프런트 모듈 (classic script 전역 공유, index.html의 로드 순서 주석이 의존 계약). 순수 로직(format/calc/dashboard-core)은 `node --test tests/js`로 검증, UI(render/charts-ui/live-ui/app-boot)는 구조 계약 테스트(structure.test.mjs)로 고정 |
| `css/` | 프런트 스타일 |
| `build_ownership_securities.py` / `data/ownership-securities.json` | 연결도용 종류주식별 주식수·시세 원본. KIS 국내 상장주식수 및 Yahoo 해외 outstanding을 수집하고 기준·조회 시각을 보존 |
| `js/holdings-analysis.js` / `css/holdings.css` | 보유 상세·선택 구간 기여·간접 환산가치를 한 표로 조립. 간접 가치는 보유 합계에 더하지 않음 |
| `js/ownership-graph.js` / `js/ownership-ui.js` / `css/ownership.css` | 다단계 지분 연결도 모델·팝업. 종목 카드의 **지분 연결도**, 종목명 옆 연결 아이콘, 보유 지분 상세에서 연다 |
| `data/summary.json` | 생성 산출물 — 메타+현재가+최근 3년 백분위용 날짜·비율. 프런트 첫 화면의 데이터 소스 |
| `data/fundamentals.json` | 생성 산출물 — 종목별 별도 자본총계·지분 장부가액·잔존자본 (원 단위) + 자회사별 출자현황 상세(`detail`: 기말 지분율·기중 취득/처분·피출자법인 최근사업연도 순이익). 실질가치 지표와 "보유 지분 상세" 표용 |
| `data/history/{id}.json` | 생성 산출물 — 종목별 컬럼형 히스토리. 선택 종목만 지연 로드 |
| `data.js` / `current.json` | 생성 산출물 — 직접 편집 금지. data.js는 분할 로드 실패 시 폴백(과도기) |
| `docs/refactoring_review_202606.html` | 구조·품질 리뷰 보고서 및 로드맵 |
| `summary.json` / `version.json` | 생성 산출물 — 허브(Value Compass)용 요약 envelope v1 (`publish_summary.py` → `pipeline/hub_summary.py`). 아래 "생태계 연동" 참고 |
| `vc-shell.js` / `vc-tokens.css` / `pipeline/vc_publish.py` | **벤더링 파일 — 직접 수정 금지.** 정본은 value-invest `static/ecosystem/`·`ecosystem/python/`, 갱신은 `node ../value-invest/scripts/sync-ecosystem.mjs --write --only holding_value` |

## 데이터 규칙

- **보유 지분 분석**: 기존 보유 지분 상세와 자회사 기여 분해를 한 표로 표시한다.
  현재 평가가치·지분율·모회사 조정시총 대비 현재 기여 비율과 선택 구간의 변화(%p)를
  함께 보여주고, 수량·순이익·지분 변동·계산 근거는 행의 **상세**에서 확인한다.
  현재 평가가치는 차트 확대 구간에 따라 과거 값으로 바뀌지 않는다. 구간 기여 변화는
  선택 구간의 정확한 시작·종료 값으로 계산하며, 어느 한쪽이 없으면 미확인으로 둔다.
  삼성전자처럼 여러 단계를 거친 종목은 **간접 보유 환산**에 대상별로 모아서 표시한다.
  환산가치 = 간접 지분율 × 대상 종류주식 시총이며, 같은 대상의 경로만 합산한다.
  간접 행의 시총 대비 비율은 원화 환산가치 ÷ 선택한 보유회사 조정시총 × 100이다.
  원화 환율이나 유효한 조정시총이 없으면 비율을 계산하지 않는다.
  중간 회사의 시가에 이미 반영된 하위 지분이므로 보유 합계·NAV·현재 비율에 더하지 않는다.
  해외 간접 가치는 환율 근거가 없으면 원 통화를 유지하며 원화 합계에 섞지 않는다.

- **지분 연결도**: `config.json`의 보유 회사 → 보유 종목을 거래소·주식 종류를 포함한 티커로
  연결한다. 어느 종목에서 열어도 같은 연결망의 상위·하위 관계가 모두 표시되며,
  공유 투자처는 한 번만 그린다. 종목을 누르면 직접 보유 관계·수량·지분율 출처를 확인하고,
  **이 종목 대시보드 보기**로 해당 지주사 화면에 이동할 수 있다. 종목 선택·확대/축소·전체 맞춤,
  모바일 내부 스크롤을 지원한다. 전체 계열사나 미등록·비상장 지분을 포함하는 조직도는 아니다.
  지분율은 명시된 설정값을 우선하고, 일반적으로 등록 보유수량 ÷ 해당 종류주식 주식수로
  계산한다. 계산이 불가능한 경우에만 유효한 공시 지분율을 참고하며, 수량으로 대신 표시하지 않는다.
  국내는 KIS의 상장주식수(자사주 포함), 해외는 Yahoo의 해당 종류주식 outstanding(자사주 제외)을
  사용한다. 자사주를 차감한 대시보드 조정주식수와는 별도다. 시총도 같은 주식수 × 원 통화 주가로
  계산하고, USD 시총에 기존 대시보드의 원화환산 자회사 가격을 사용하지 않는다.
  기준 종목과 살펴볼 종목을 따로 선택하면 경로를 강조하고 직접·간접 비율을 구분한다.
  간접 비율은 각 경로의 지분율을 곱한 뒤 합산한다. KCC→삼성전자처럼 여러 경로가 있으면
  계산 근거를 펼쳐 각 경로와 산식을 확인할 수 있다. 관련 경로에 순환·미확인 비율·100% 초과 합계가
  있으면 합산하지 않는다. 등록된 지분의 경제적 노출 참고값이며 의결권 비율을 뜻하지 않는다.
  공시 기준일과 설정 수량의 차이, 중간 법인 경유·종류주식 합산 등은 상세 주석에 표시한다.
  `update-current.yml`에서 주식수 수집 결과를 24시간 캐시하고 실패 시 직전 출처·조회 시각을 보존한다.
  제공자에 거래 시점이 없으면 조회 시각으로만 표시한다. Berkshire Class A의 분모·시총에
  전체 회사의 A 환산 주식수나 회사 전체 시총을 사용하지 않는다.

- **비율** = Σ(자회사 보유수량 × 자회사 종가[× 환율]) ÷ (조정주식수 × 지주사 종가) × 100.
  공시 이력이 있는 날짜에는 직전 결산일 수량을 최대 190일 적용한다. 수량을 확인하지 못한
  날짜는 기존 추정 이력을 보존하고, 새 날짜는 현재 보유수량 기준 추정으로 표시한다.
  차트 선과 툴팁 및 CSV에서 계산 기준을 구분한다. 공시 사이의 실제 매매일은 알 수 없어
  일별 비율은 추정치다. 장중 스냅샷은 현재 카드에 표시한다.
  구조 변경 전 이력은 별도 구간으로 보존하며 현 구조의 백분위와 전체 중앙값에서 제외한다.
  2026-12-04 복구에는 공시 이력 적용 전 배포본의 추정치와 한화 인적분할 전 2026-07-29까지의
  보존 이력을 사용했다. 이후 일봉 재수집은 기존 날짜의 공시 수량을 확인하면 그 값을 우선한다.
  이력이 없는 종목은 현재 `sharesHeld`와 조정주식수(`holdingAdjustedShares` 또는
  발행주식수 − 자사주)를 쓴다. 그래프에 계산 기준을 표시한다.
- **보유수량 자동 수집**. `update-share-history.yml`이 매주 OpenDART 정기보고서를
  2015년부터 확인한다. 모회사 출자현황에 수량이 없으면 투자처의 같은 결산일 최대주주
  현황에서 모회사 명의와 주식 종류가 일치하는 개별 행을 찾는다. 모회사 보통주
  유통주식수와 모든 추적 종목의 수량이 있는 날짜만 저장한다. 수량 유사도나 이름
  부분 일치로 종목을 추정하지 않는다. 가격 원천의 분할·병합으로 주식수 기준을 맞춘다.
  DART 웹 뷰어에 연결할 수 없으면 OpenDART 공시 원본 파일에서 같은 표를 읽는다.
  분할·병합 전 마지막 거래일과 재개일 사이의 공시는 주식수 기준이 확인될 때까지 제외한다.
  검토한 예외는 `share_history.json`에 결산일·원문·수량을 등록하며, 같은 날의
  자동 수집 결과보다 우선한다. 이력 변경 시 해당 종목의 과거 구간을 다시 계산한다.
  `estimateFrom`은 조광피혁처럼 현재 추적 자산의 이전 취득·수량 근거가 부족한 종목에
  추정 데이터를 표기할 수 있는 시작일을 지정한다.
- **validFrom** (pair 선택 필드, `YYYY-MM-DD`): 현 지분 구조 성립일. 이 날짜 이전 구간은
  히스토리를 생성하지 않는다. 분할·지주전환 종목에서 현재 지분을 과거에 소급해
  허구 비율이 생기는 것을 막는다. *(분할 신설·지주 전환 종목은 반드시 설정할 것.
  파이프라인이 최대 비율 1,500% 초과 종목을 validFrom 후보로 경고한다.)*
  예: `seah_holdings`는 기아특수강(001430)이 2003-11 세아그룹에 인수되어
  `validFrom: 2004-01-01` — 설정 전에는 2002년에 4,006% 같은 허구 비율이 기록됐었다.
- **전체 중앙값** (`_average`): 그날 데이터가 있는 종목 비율의 **중앙값**.
  구성 종목이 20개 미만인 날짜는 산출하지 않는다(소표본 왜곡 방지).
  `mean`(단순평균)·`count`(구성 종목 수)가 함께 기록된다.
- **보존 정책**: 최근 730일은 일별, 그 이전은 ISO 주 단위(주 마지막 거래일)로 다운샘플.
- **신규 종목 추가 시**: 해당 종목만 전체 기간을 수집하고 기존 종목의 누적 히스토리는
  유지한다. (과거의 "신규 1개 = 전 종목 풀 재빌드" 동작은 제거됨)
- **증분 수집 시작일**: 가장 뒤처진 종목의 마지막 날짜 −5일 기준(거래정지 복귀 시
  공백 자동 회복), 단 최신 종목 기준 90일 하한(영구 정지 종목의 무한 후행 방지).
- **분할 산출물 포맷**: `data/history/{id}.json`은 컬럼형
  (`{dates:[], holdingPrice:[], ratio:[], …, subs:{이름:{price,value,ratio}}}`).
  프런트의 `rowsFromColumnar`가 행 배열로 복원하며, 행 포맷과 무손실 동치임을
  pytest와 브라우저 스모크 테스트로 고정해 두었다. data.js 폴백은 분할 로드
  실패 시(배포 전환기·롤백)에만 쓰인다 — 안정화 후 제거 예정.
- **실질가치** (현재 상태 전용 지표, 추이 없음):
  - **잔존자본** = 지주사 **별도(개별)재무제표 자본총계** − **리스트 자회사 지분 장부가액 합계**.
    자회사 지분을 걷어낸 모회사 자체 순자산이다.
  - **잔존자본 비율** = 잔존자본 ÷ 조정시가총액 × 100. **실질가치** = 지분가치 비율 + 잔존자본 비율.
  - 자본총계와 추적 지분별 장부가액은 같은 결산일을 사용한다. 분기 공시 원문의 타법인 출자현황에 신고된 단위를 적용하고, 개별 장부가액은 접수번호에 연결된 별도재무제표 주석으로도 보완한다.
  - 최신 분기에 추적 지분 전체의 개별 장부가액이 있으면 그 분기를 사용한다. 일부가 빠지면 확인 가능한 직전 결산일을 찾고, 카드에 실제 적용한 재무 기준일을 표시한다. 같은 결산일 금액이 확인되지 않으면 실질가치를 표시하지 않는다.
  - 지분 시가와 조정시가총액은 현재가를 적용한다. 공정가치 지분을 분기 말 종가로 복원한 경우 실질가치에 `약`을 표시한다.
  - 지분 장부가액 합계가 별도 자본총계를 넘으면 잔존자본은 음수로 표시한다.
- **백분위 칩**: 카드에 표시된 최신 비율이 최근 1년/3년 분포에서 차지하는 백분위(%).
  `data/summary.json`의 `percentileHistory`(최근 3년 날짜·비율)로 전체 히스토리 로드 전에도
  계산하며, 실시간 시세가 들어오면 같은 날짜는 교체하고 새 날짜는 추가한다. 저장된
  `pctile1y`/`pctile3y`는 일별 종가 참고값이며 UI에서는 사용하지 않는다.
  3년 창은 730일 이전 주간 다운샘플 구간을 포함하므로 근사치다. 표본 30개 미만이면 생략.
  상세의 **백분위 (그래프 구간)**는 선택 기간과 확대 범위를 기준으로 하므로 카드와
  다를 수 있다. 두 화면 모두 해당 구간 표본 중 현재 비율 이하인 비중을 정수로 반올림한다.

## 데이터 품질 가드

`fetch_data.py`는 산출물을 쓰기 전에 직전 `data.js`와 비교해 다음을 검사한다:

- **실패(커밋 차단)**: 종목 히스토리 시작일 후퇴, 포인트 수 10% 초과 감소
  (재수집 대상·validFrom 의도적 절단은 경고로 완화)
- **경고(로그만)**: 최대 비율 1,500% 초과(validFrom 후보), 마지막 데이터가 전체
  최신일보다 14일 이상 뒤처진 종목(거래정지 등)

가드 실패 시 워크플로우가 빨갛게 실패하고 data.js는 변경되지 않는다.
직전 데이터는 매 실행 전 **Actions 아티팩트(`data-backup-<run_id>`, 90일 보존)**로
백업되므로, 잘못된 커밋이 발생해도 아티팩트를 내려받아 복원할 수 있다.

## 운영

- **종목 추가/편집**: `admin.html` (GitHub Pages) → fine-grained PAT(Contents RW) 필요.
  저장하면 config.json 커밋 → holdings 워크플로우가 api/holdings.json 재생성 →
  data 워크플로우가 신규 종목만 수집.
- **전체 재생성**: admin의 "전체 재생성" 버튼 또는 `update-data.yml` 수동 실행에서
  `full_rebuild: true`. 전 종목이 현재 시점 Yahoo 조정가로 재계산되므로 과거 비율이
  소급 변동한다 — 꼭 필요할 때만.
- **잔존자본 갱신**: `update-fundamentals.yml`이 주 1회(월 06:30 KST) OpenDART를 훑어
  `data/fundamentals.json`을 갱신하고, 값이 바뀐 경우에만 커밋한다. 정기보고서 제출
  시즌(3월·5월·8월·11월 중순) 직후 자동 반영된다. `DART_API_KEY` Secret이 필요하다.
  자동 매칭이 안 되는 종목은 `fundamentals_overrides.json`에 예외를 적는다
  (현재 영풍/조광피혁/INVENI/세방 4건 — 파일 안에 사유를 적어 두었다).
  같은 투자처의 다른 종류 주식이 별도 행으로 잡히면 `dartInvestmentExclude`로 뺀다
  (주식 종류 표기는 매칭 정규화에서 지워져 보통주/우선주가 기본으로 합산되기 때문).
- **스케줄**: data 일 1회(20:00 UTC = KST 05:00), current 주중 10분 간격,
  fundamentals 주 1회, CI(pytest)는 Python 변경 시.
- **동시성**: 세 워크플로우가 `data-commit` concurrency 그룹을 공유하고, push는
  `pull --rebase` + 4회 재시도.

### 환경 변수 / Secrets

| 이름 | 용도 | 기본값 |
|---|---|---|
| `KIS_APP_KEY` / `KIS_APP_SECRET` (Secrets) | KIS Open API 직접 호출 (1차 시세 소스) | 미설정 시 프록시로 폴백 |
| `KIS_PROXY_BASE_URL` (Variable) | KIS 프록시 주소 | `http://ducklove.duckdns.org:3288` |
| `HOLDING_VALUE_PRICE_API_URL` | 내부 가격 API (LAN) | `http://192.168.68.84:8400/...` |
| `HOLDING_VALUE_PRICE_API` | `0`이면 내부 API 비활성 | `1` |
| `DART_API_KEY` (Secret) | OpenDART 인증키 — 별도 자본총계·타법인 출자현황 수집 | 미설정 시 실질가치 지표 갱신 불가 |
| `TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID` (Secrets) | 비율 임계 교차 알림 (선택) | 미설정 시 알림 비활성 |

> **권고**: 현재 장중 시세의 사실상 전부가 개인 프록시 한 대에 의존한다.
> 저장소 Secrets에 KIS 키를 설정해 직접 호출을 1차로 승격할 것.

### 비율 임계 알림 (Telegram)

1. 봇 생성(@BotFather) 후 `TELEGRAM_BOT_TOKEN`, 채팅 ID를 `TELEGRAM_CHAT_ID`로 Secrets 등록
2. admin에서 종목별 알림 하한/상한(%) 설정 (config의 `alertBelow`/`alertAbove`)
3. 장중 스냅샷(10분 주기)에서 비율이 임계를 **교차하는 순간 1회** 발송
   (직전 스냅샷과 비교해 같은 쪽이면 재발송하지 않음 — 상태 파일 불필요)

## Value Compass 생태계 연동

허브 레지스트리(value-invest `config/ecosystem.json`)의 도구 id는 **`holding_value`**
(integrationKey `holdingValue`, handoff·보유 배지 대상)다.

- **벤더링 (직접 수정 금지)**: `vc-shell.js`·`vc-tokens.css`, `index.html` head의
  `<!-- vc:theme-boot -->` 블록, 허브 보유 배지 `?v=` 태그, `pipeline/vc_publish.py`는 허브가 정본이다.
  바꾸려면 허브에서 고친 뒤 이 저장소 루트에서
  `node ../value-invest/scripts/sync-ecosystem.mjs --write --only holding_value`로 다시 복사한다
  (`--write` 없이 실행하면 검증만).
- **에코시스템 바·테마**: body 맨 위 `<vc-shell tool="holding_value">`(JS가 막히면 안쪽
  `Value Compass ↗` 링크가 보인다). 쌍을 고르면 `VCShell.setStock`으로 "허브에서 분석 ↗" 칩이 뜬다
  (`js/app-boot.js`). 🌓 토글은 `VCShell.setTheme`, 캔버스 차트는 `vc:themechange`에 다시 그린다.
  `--up`/`--down`은 `--vc-up`/`--vc-down`(상승=빨강, 하락=파랑), 본문 폰트는 `--vc-font-sans`.
- **인바운드 딥링크**
  - `?code=<지주사 종목코드 | pair id>` — 해당 쌍 선택(못 찾으면 첫 쌍). 선택을 바꾸면 URL도 갱신한다.
  - `?theme=dark|light` — 첫 페인트 전에 적용, 저장하지 않는다(없으면 공용 `theme` 키 → OS 설정).
  - `?embed`(`0`/`false` 제외)·`?headless=1` → `html[data-embed]`, `?vc-shell=0`·iframe — 에코시스템 바 숨김.
  - `#vc-held=코드:수량,…` — 허브 `/go/holding_value` handoff가 붙이는 보유 스냅샷(배지 스크립트가 읽고 지운다).
- **발행 요약**: `update-current.yml`이 `fetch_current.py` 다음에 `python publish_summary.py`(네트워크 없음)로
  루트(= Pages 루트) `summary.json`·`version.json`을 만든다. 값이 같으면 다시 쓰지 않고, 실패해도
  `current.json` 커밋은 막지 않는다. `asOf` = current.json `generatedAt`. 허브는
  `https://ducklove.github.io/holding_value/summary.json`을 먼저 읽고 실패하면 `current.json`으로 폴백한다.
  계약: [data-contract.md](https://github.com/ducklove/value-invest/blob/master/docs/ecosystem/data-contract.md) §6.1.
  쌍마다 `ratioPct1y`·`ratioPct3y`(카드 칩과 같은 식으로 현재 비율을 다시 계산)와 분포 끝 날짜 `ratioPctEnd`도 싣는다.
  허브 기회 보드·종목 360°·액션 보드가 쓴다. 일봉 작업이 멈추면 `ratioPctEnd`가 그 날짜에 머문다.
- **사용하는 허브 서비스**
  - 보유 배지: 허브 `/js/portfolio-held-badges.js`가 `data-portfolio-code`/`data-portfolio-price` 라벨에
    **보유** 배지를 붙인다(`#vc-held` 스냅샷이 없으면 `/api/portfolio/held-codes` 쿠키 조회).
  - kis-proxy: `fetch_current.py`가 `KIS_PROXY_BASE_URL`(기본 `http://ducklove.duckdns.org:3288`,
    저장소 Variables로 변경)에서 국내 시세·지수를 받고, 브라우저 실시간 갱신(`js/live-ui.js`)은
    HTTPS `:3298`의 `/v1/naverfinance/…`·`/v1/indexes/…`를 쓴다.
  - `/api/internal/notify`·`/api/asset-quotes`·finance-pi는 쓰지 않는다(임계 알림은 자체 Telegram,
    워크플로우 실패는 GitHub 이슈).

## 로컬 실행

```bash
pip install -r requirements.txt
python fetch_data.py            # 증분 갱신 (data.js)
python fetch_data.py --full     # 전체 재생성 (주의: 과거 값 소급 변동)
python fetch_current.py         # 장중 스냅샷 (current.json)
python publish_summary.py       # 허브용 summary.json/version.json (오프라인, 변경 시에만 쓰기)
DART_API_KEY=... python fetch_fundamentals.py            # 잔존자본 (data/fundamentals.json)
DART_API_KEY=... python fetch_fundamentals.py --only lg_corp   # 일부 종목만 갱신
python -m pytest -q             # 테스트
node --test tests/js            # JS 단위 테스트
python -m http.server 8000      # 대시보드: http://localhost:8000
```

## 알려진 한계 / 로드맵

상세는 `docs/refactoring_review_202606.html` 참고. 요약:

- 다중 자회사 페어는 막내 자회사 상장일부터 히스토리가 시작된다(교집합 설계).
- 차트 x축이 인덱스 간격이라 730일 이전 주간 구간이 시간적으로 압축되어 보인다
  (Phase 3 시간축 전환 예정).
- admin.html의 PAT는 localStorage에 저장된다. 공용 브라우저에서 사용 금지,
  사용 후 "토큰 삭제" 권장.
- 카드의 `*`는 설정 보유수량과 공시 기말수량의 차이 등 확인 사항을 표시한다. 재무 기준일과 확인 사항은 실질가치 툴팁에서 확인할 수 있다.
- 코스맥스비티아이·한국콜마홀딩스·오리온홀딩스 등 분할 종목은 자회사 신규 상장일
  교집합으로 자체 절단됨을 확인했다. 조광피혁은 버크셔 A주와 애플 수량을 모두 확인한
  첫 결산일부터 표시한다.
