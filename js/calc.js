// js/calc.js — 순수 계산/데이터 변환 유틸 (classic script 전역 공유)
// GitHub Pages 정적 서빙 환경이라 ES module 대신 전역 함수로 공유한다.
// 로드 순서: js/format.js → js/calc.js → index.html 본체(startDashboard).
// 브라우저에선 format.js가 만든 전역(parseRawNumber/pickDefined/parseDateKey)을 그대로 쓰고,
// Node(node:test) 환경에서만 require로 같은 이름을 파일 스코프에 바인딩한다.
// (브라우저에서 아래 var 선언은 이미 존재하는 전역 바인딩에 대한 no-op이다.)
if (typeof module !== 'undefined' && module.exports) {
  var __format = require('./format.js');
  var parseRawNumber = __format.parseRawNumber;
  var pickDefined = __format.pickDefined;
  var parseDateKey = __format.parseDateKey;
}

// 분할 히스토리(컬럼형) 행 필드
const HISTORY_COLUMNS = ['holdingPrice', 'subsidiaryPrice', 'holdingValue', 'marketCap', 'ratio', 'sma250', 'ema01', 'mean', 'count',
  'shareDate', 'historyBasis'];

function clamp(value, min, max) {
  return Math.min(Math.max(value, min), max);
}

function medianOf(values) {
  if (!values || !values.length) return NaN;
  const sorted = values.slice().sort(function(a, b) { return a - b; });
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
}

function withAlpha(color, alpha) {
  const hex = color.replace('#', '');
  if (hex.length !== 6) return color;
  const r = parseInt(hex.slice(0, 2), 16);
  const g = parseInt(hex.slice(2, 4), 16);
  const b = parseInt(hex.slice(4, 6), 16);
  return 'rgba(' + r + ', ' + g + ', ' + b + ', ' + alpha + ')';
}

function chunkArray(items, size) {
  const chunks = [];
  for (let i = 0; i < items.length; i += size) {
    chunks.push(items.slice(i, i + size));
  }
  return chunks;
}

// --- 잔존자본 / 실질가치 ---
// 잔존자본 = 지주사 별도재무제표 자본총계 − 리스트 자회사 지분 장부가액 합계 (data/fundamentals.json, 원 단위).
// 자회사 지분을 걷어낸 모회사 자체 순자산이라, 지분가치 비율만으로는 안 보이던
// "본체가 시총 대비 얼마나 남아 있는가"를 더해 준다.
// 분모(조정시가총액)는 실시간 주가로 갱신되는 값(억원)이라 이 비율도 자동으로 따라 움직인다.
const WON_PER_OK = 1e8;

function residualCapitalRatio(residualEquityWon, marketCapOk) {
  if (typeof residualEquityWon !== 'number' || !Number.isFinite(residualEquityWon)) return null;
  if (typeof marketCapOk !== 'number' || !Number.isFinite(marketCapOk) || marketCapOk <= 0) return null;
  return (residualEquityWon / WON_PER_OK) / marketCapOk * 100;
}

// 실질가치 = 보유지분 비율 + 잔존자본 비율. 둘 중 하나라도 없으면 산출하지 않는다.
function effectiveValueRatio(holdingRatio, residualRatio) {
  if (typeof holdingRatio !== 'number' || !Number.isFinite(holdingRatio)) return null;
  if (typeof residualRatio !== 'number' || !Number.isFinite(residualRatio)) return null;
  return holdingRatio + residualRatio;
}

// pair.current(실시간 반영) + pair.fundamentals(분기성 공시)를 묶어 현재 상태 지표를 만든다.
function buildEffectiveValue(pair) {
  if (!pair || pair.isAverage) return null;
  const fundamentals = pair.fundamentals;
  const current = pair.current || {};
  if (!fundamentals || typeof fundamentals.residualEquity !== 'number') return null;
  if (fundamentals.equityDate && fundamentals.equityDate !== fundamentals.bookValueDate) return null;
  const residualRatio = residualCapitalRatio(fundamentals.residualEquity, current.marketCap);
  if (residualRatio == null) return null;
  return {
    residualEquityOk: fundamentals.residualEquity / WON_PER_OK,
    residualRatio,
    effectiveRatio: effectiveValueRatio(current.ratio, residualRatio),
    equityReport: fundamentals.equityReport,
    bookValueReport: fundamentals.bookValueReport,
    valuationDate: fundamentals.equityDate,
    latestEquityDate: fundamentals.latestEquityDate,
    estimated: fundamentals.subsidiaries?.some(sub => sub.matchHow === 'quarterEndFairValue') || false,
    warnings: fundamentals.warnings || [],
  };
}

function derivePreviousPrice(price, changePct) {
  if (typeof price !== 'number' || !Number.isFinite(price)) return null;
  if (typeof changePct !== 'number' || !Number.isFinite(changePct)) return null;
  const denominator = 1 + changePct / 100;
  return denominator ? price / denominator : null;
}

function isKoreanTicker(ticker) {
  return /\.K[QS]$/.test(String(ticker || ''));
}

function signedKoreanChange(value, signCode) {
  const number = parseRawNumber(value);
  if (number == null) return null;
  const code = String(signCode || '');
  if (code === '4' || code === '5') return -Math.abs(number);
  if (code === '1' || code === '2') return Math.abs(number);
  if (code === '3') return 0;
  return number;
}

function rowsFromColumnar(columnar) {
  const dates = columnar.dates || [];
  const subNames = columnar.subs ? Object.keys(columnar.subs) : [];
  const rows = new Array(dates.length);
  for (let i = 0; i < dates.length; i++) {
    const row = { date: dates[i] };
    for (const key of HISTORY_COLUMNS) {
      if (columnar[key]) row[key] = columnar[key][i];
    }
    if (subNames.length) {
      const subs = [];
      for (const name of subNames) {
        const series = columnar.subs[name];
        if (series.price[i] == null && series.value[i] == null && series.ratio[i] == null) continue;
        subs.push({ name: name, price: series.price[i], value: series.value[i], ratio: series.ratio[i] });
      }
      if (subs.length) row.subsidiaries = subs;
    }
    rows[i] = row;
  }
  return rows;
}

function parseNaverQuote(quote) {
  const price = parseRawNumber(pickDefined(quote?.closePriceRaw, quote?.closePrice));
  const change = parseRawNumber(pickDefined(
    quote?.compareToPreviousClosePriceRaw,
    quote?.compareToPreviousClosePrice,
  ));
  return {
    price,
    previousPrice: price != null && change != null ? price - change : null,
    changePct: parseRawNumber(pickDefined(quote?.fluctuationsRatioRaw, quote?.fluctuationsRatio)),
  };
}

function parseProxyQuote(payload) {
  const summary = payload?.summary || {};
  const raw = payload?.raw || {};
  const signCode = pickDefined(raw.prdy_vrss_sign, raw.rf, summary.change_sign, summary.change_code);
  const price = parseRawNumber(pickDefined(
    summary.current_price,
    summary.regular_market_price,
    raw.stck_prpr,
    raw.nv,
  ));
  const rawChange = pickDefined(
    summary.change,
    summary.change_amount,
    raw.prdy_vrss,
    raw.cv,
  );
  const change = signedKoreanChange(rawChange, signCode);
  const previous = parseRawNumber(pickDefined(
    summary.previous_close,
    raw.stck_sdpr,
    raw.pcv,
  ));
  const previousPrice = previous != null
    ? previous
    : price != null && change != null ? price - change : null;

  return {
    price,
    previousPrice,
    changePct: signedKoreanChange(pickDefined(
      summary.change_rate,
      summary.change_pct,
      summary.changePct,
      raw.prdy_ctrt,
      raw.cr,
    ), signCode),
  };
}

function buildLiveMarketMetric(quote, defaults) {
  defaults = defaults || {};
  if (!quote) return null;
  const price = parseRawNumber(pickDefined(quote.closePriceRaw, quote.closePrice));
  if (price == null) return null;
  return {
    id: defaults.id || quote.itemCode || quote.symbolCode || quote.reutersCode,
    name: defaults.name || quote.stockName || quote.indexName || defaults.id,
    price,
    change: parseRawNumber(pickDefined(
      quote.compareToPreviousClosePriceRaw,
      quote.compareToPreviousClosePrice,
    )),
    changePct: parseRawNumber(pickDefined(quote.fluctuationsRatioRaw, quote.fluctuationsRatio)),
    source: '네이버 증권',
    priceDecimals: defaults.priceDecimals == null ? 2 : defaults.priceDecimals,
  };
}

function buildProxyMarketMetric(payload, defaults) {
  defaults = defaults || {};
  if (!payload) return null;
  const summary = payload.summary || {};
  const raw = payload.raw || {};
  const price = parseRawNumber(pickDefined(summary.current_price, raw.bstp_nmix_prpr));
  if (price == null) return null;
  const signCode = pickDefined(raw.prdy_vrss_sign, summary.change_sign, summary.change_code);
  const change = signedKoreanChange(
    pickDefined(summary.change, raw.bstp_nmix_prdy_vrss),
    signCode,
  );
  return {
    id: defaults.id || payload.market || payload.index_code,
    name: defaults.name || payload.market || defaults.id,
    price,
    change,
    changePct: signedKoreanChange(pickDefined(summary.change_rate, raw.bstp_nmix_prdy_ctrt), signCode),
    source: '내부 KIS 프록시',
    priceDecimals: defaults.priceDecimals == null ? 2 : defaults.priceDecimals,
  };
}

// 시간축 스케일: 포인트 순번이 아닌 실제 날짜 간격으로 x좌표를 배치한다.
// (730일 이전 주간 다운샘플 구간이 일별 구간 대비 5배 압축되어 보이던 왜곡 해소)
function buildTimeScale(hist, padLeft, cW) {
  const xs = new Array(hist.length);
  if (!hist.length) return xs;
  const t0 = parseDateKey(hist[0].date).getTime();
  const span = parseDateKey(hist[hist.length - 1].date).getTime() - t0 || 1;
  for (let i = 0; i < hist.length; i++) {
    xs[i] = padLeft + ((parseDateKey(hist[i].date).getTime() - t0) / span) * cW;
  }
  return xs;
}

function nearestIndexForX(xs, mx) {
  if (!xs.length) return -1;
  let lo = 0;
  let hi = xs.length - 1;
  while (hi - lo > 1) {
    const mid = (lo + hi) >> 1;
    if (xs[mid] < mx) lo = mid;
    else hi = mid;
  }
  return (mx - xs[lo]) <= (xs[hi] - mx) ? lo : hi;
}

function drawTimeAxisLabels(ctx, hist, xs, padLeft, cW, y) {
  const labelCount = Math.min(6, hist.length);
  let lastIdx = -1;
  for (let i = 0; i < labelCount; i++) {
    const targetX = padLeft + (labelCount === 1 ? 0 : (i / (labelCount - 1)) * cW);
    const idx = nearestIndexForX(xs, targetX);
    if (idx === lastIdx) continue;
    lastIdx = idx;
    ctx.fillText(hist[idx].date.slice(2), xs[idx], y);
  }
}

// UMD-lite: Node(node:test) 환경에서만 CommonJS export. 브라우저에선 전역 함수로 사용.
if (typeof module !== 'undefined' && module.exports) {
  module.exports = {
    HISTORY_COLUMNS,
    WON_PER_OK,
    clamp,
    medianOf,
    residualCapitalRatio,
    effectiveValueRatio,
    buildEffectiveValue,
    withAlpha,
    chunkArray,
    derivePreviousPrice,
    isKoreanTicker,
    signedKoreanChange,
    rowsFromColumnar,
    parseNaverQuote,
    parseProxyQuote,
    buildLiveMarketMetric,
    buildProxyMarketMetric,
    buildTimeScale,
    nearestIndexForX,
    drawTimeAxisLabels,
  };
}
