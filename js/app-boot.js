// js/app-boot.js — 데이터 로드 + 대시보드 부트스트랩(초기화 순서·선택/URL 동기화·핀·테마·CSV) (DOM 의존)
// classic script 전역 공유. 로드 순서 계약(index.html):
//   format.js → calc.js → dashboard-core.js → render.js → charts-ui.js → live-ui.js → app-boot.js
// index.html 인라인은 loadDashboardData()로 데이터를 받고 startDashboard(stockData)를 호출한다.
// startDashboard는 공유 상태를 담는 app 컨텍스트를 만들고, render/charts/live 모듈 팩토리의
// 반환 함수를 app에 붙인 뒤 초기 렌더·이벤트 배선을 수행한다.

const PINNED_PAIRS_STORAGE_KEY = 'holdingValuePinnedPairIds';

// 분할 데이터(data/summary.json + data/history/*.json 지연 로드) 우선, 실패 시 data.js 폴백.
// 첫 화면은 요약(최근 3년 백분위용 날짜·비율 포함)만으로 그리고, 차트 히스토리는 선택 종목만 받아온다.
function loadDashboardData() {
  function fromSplit() {
    return fetch('data/summary.json', { cache: 'no-store' })
      .then(function(res) {
        if (!res.ok) throw new Error('summary HTTP ' + res.status);
        return res.json();
      })
      .then(function(summary) {
        if (!summary || !Array.isArray(summary.pairs) || !summary.pairs.length) {
          throw new Error('summary 비어 있음');
        }
        var pairs = summary.pairs.map(function(pair) {
          return Object.assign({}, pair, {
            history: [],
            percentileHistory: rowsFromColumnar(pair.percentileHistory || {}),
          });
        });
        return {
          lastUpdated: summary.lastUpdated,
          pairs: pairs,
          __split: true,
          __version: encodeURIComponent(summary.lastUpdated || ''),
        };
      });
  }
  function fromLegacy() {
    return new Promise(function(resolve, reject) {
      var script = document.createElement('script');
      script.src = 'data.js';
      script.onload = function() {
        if (typeof STOCK_DATA !== 'undefined') resolve(STOCK_DATA);
        else reject(new Error('STOCK_DATA 없음'));
      };
      script.onerror = function() { reject(new Error('data.js 로드 실패')); };
      document.head.appendChild(script);
    });
  }
  const initialSnapshot = fetch('current.json', { cache: 'no-store' })
    .then(res => res.ok ? res.json() : null)
    .catch(() => null);
  const stockData = fromSplit().catch(function(err) {
    console.warn('분할 데이터 로드 실패, data.js로 폴백:', err);
    return fromLegacy();
  }).then(attachFundamentals);
  return Promise.all([stockData, initialSnapshot]).then(([data, snapshot]) => {
    const snapshotDate = snapshot?.session?.date || snapshot?.lastUpdated?.slice(0, 10);
    const summaryDate = data.lastUpdated?.slice(0, 10);
    if (snapshotDate && (!summaryDate || snapshotDate >= summaryDate)) {
      window.CURRENT_DATA = snapshot;
    }
    return data;
  });
}

// 잔존자본(별도 총자본 − 자회사 지분 장부가액)은 정기보고서 시즌에만 바뀌는 값이라
// 가격 데이터와 별도 파일로 둔다. 없거나 실패해도 대시보드 본체는 그대로 뜬다.
function attachFundamentals(stockData) {
  return fetch('data/fundamentals.json', { cache: 'no-store' })
    .then(function(res) {
      if (!res.ok) throw new Error('fundamentals HTTP ' + res.status);
      return res.json();
    })
    .then(function(payload) {
      const byId = (payload && payload.pairs) || {};
      for (const pair of stockData.pairs || []) {
        const record = byId[pair.id];
        // 잔존자본이 없어도(자본총계 미수집 등) 자회사 공시 상세(보유 지분 상세 표)는
        // 쓸 수 있으므로 subsidiaries가 있으면 붙인다. 실질가치 산출 여부는
        // buildEffectiveValue(js/calc.js)가 residualEquity를 직접 확인한다.
        if (record && (typeof record.residualEquity === 'number' || Array.isArray(record.subsidiaries))) {
          pair.fundamentals = record;
          if (record.holdingName && pair.holdingName && pair.holdingName !== record.holdingName) {
            if (pair.name?.startsWith(pair.holdingName + '→')) {
              pair.name = record.holdingName + pair.name.slice(pair.holdingName.length);
            }
            pair.holdingName = record.holdingName;
          }
        }
      }
      stockData.fundamentalsGeneratedAt = payload && payload.generatedAt;
      return stockData;
    })
    .catch(function(err) {
      console.warn('fundamentals.json 로드 실패 — 실질가치 지표를 생략합니다:', err);
      return stockData;
    });
}

function startDashboard(STOCK_DATA) {
  window.STOCK_DATA = STOCK_DATA; // 콘솔 디버깅/외부 접근용
  const queryParams = new URLSearchParams(location.search);
  const initialCode = (queryParams.get('code') || '').trim();
  let holdingCodePromise = null;
  let hasRendered = false;
  const pinnedPairIds = loadPinnedPairIds();

  // 모듈 간 공유 상태 컨텍스트. 원본 인라인 스크립트의 클로저 변수를 속성으로 옮긴 것.
  // (렌더/차트/라이브 팩토리가 같은 객체를 읽고 쓴다 — 재할당이 아닌 속성 갱신만 한다.)
  const app = {
    stockData: STOCK_DATA,
    pairs: STOCK_DATA.pairs,
    selectedIdx: 0,
    periodDays: 0, // 0 = all
    pricePeriodDays: 0,
    ratioZoom: createZoomState(),
    priceZoom: createZoomState(),
    holdingCodeById: {},
    latestSnapshotVersion: 0,
    latestAppliedSnapshotMs: 0,
    todayOverviewData: null,
    lastRefreshError: '',
  };
  app.holdingCodeById = buildHoldingCodeMapFromPairs();
  app.selectedIdx = getInitialSelectedIdx();
  app.latestSnapshotVersion = getSnapshotVersion(window.CURRENT_DATA) || getSnapshotVersion(STOCK_DATA);
  app.latestAppliedSnapshotMs = app.latestSnapshotVersion || 0;

  // 부트 스코프 함수를 app에 공유(렌더/차트/라이브 모듈이 사용)
  app.buildTodaySummary = buildTodaySummary;
  app.renderAll = renderAll;
  app.setSelectedIdx = setSelectedIdx;
  app.setSelectedPairById = setSelectedPairById;
  app.isPairPinned = isPairPinned;
  app.togglePinnedPair = togglePinnedPair;
  app.getFilteredHistory = getFilteredHistory;

  Object.assign(app, createDashboardRenderers(app));
  Object.assign(app, createDashboardCharts(app));
  Object.assign(app, createDashboardLive(app));
  Object.assign(app, createOwnershipGraphView(app));

  applyTheme(loadTheme(), false);

  // --- Apply live data ---
  app.applyCurrentData();
  sortPairsByCurrentRatio();
  app.todayOverviewData = buildTodaySummary();

  // --- Init ---
  // 분할 모드면 카드/표를 즉시 그리고, 평균·선택 종목 히스토리만 받아 차트를 그린다.
  app.updateLastUpdatedText();
  app.renderTodayOverview();
  app.renderCards();
  app.renderTable();
  Promise.all([
    app.ensureHistory(app.pairs.find(function(pair) { return pair.isAverage; })),
    app.ensureHistory(app.pairs[app.selectedIdx]),
  ]).then(function() {
    app.renderTodayOverview(); // 평균 스파크라인은 히스토리 하이드레이션 후 갱신
    app.renderCards(); // 구버전 summary도 선택 종목 히스토리를 받으면 백분위를 계산한다
    app.renderChart();
    app.renderPriceChart();
    app.renderStats();
    hasRendered = true;
  });
  app.bindPeriodBtns();
  app.bindPricePeriodBtns();
  app.bindDataZoomControls();
  app.bindRefreshButton();
  bindCsvExport();
  bindThemeToggle();
  app.bindOwnershipGraph();
  resolveSelectionFromQuery();
  syncShellStock();
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', syncShellStock, { once: true });
  }

  // --- Auto-refresh ---
  app.bindAutoRefresh();
  app.refreshCurrentPrices();

  // Resize
  window.addEventListener('resize', () => { app.renderChart(); app.renderPriceChart(); });

  function bindCsvExport() {
    var button = document.getElementById('csvExportBtn');
    if (!button) return;
    button.addEventListener('click', function() {
      const pair = app.pairs[app.selectedIdx];
      if (!pair) return;
      const hist = getFilteredHistory(pair);
      if (!hist.length) return;

      const columns = ['date', 'holdingPrice', 'subsidiaryPrice', 'holdingValue', 'marketCap', 'ratio', 'sma250', 'ema01'];
      if (pair.isAverage) {
        columns.push('mean', 'count');
      }
      const lastEntry = hist[hist.length - 1];
      const subNames = getStackedSubsidiarySeries(hist).map(sub => sub.name);

      const header = columns.slice();
      if (!pair.isAverage) header.push('계산 기준', '공시 기준일');
      subNames.forEach(function(name) {
        header.push(name + ' price', name + ' ratio');
      });
      const lines = [header.map(escapeCsvValue).join(',')];
      hist.forEach(function(entry) {
        const row = columns.map(function(key) { return escapeCsvValue(entry[key]); });
        if (!pair.isAverage) row.push(escapeCsvValue(historyBasisLabel(entry)), escapeCsvValue(entry.shareDate));
        subNames.forEach(function(name) {
          const sub = Array.isArray(entry.subsidiaries)
            ? entry.subsidiaries.find(function(item) { return item.name === name; })
            : null;
          row.push(escapeCsvValue(sub ? sub.price : null), escapeCsvValue(sub ? sub.ratio : null));
        });
        lines.push(row.join(','));
      });

      const blob = new Blob(['\ufeff' + lines.join('\n')], { type: 'text/csv;charset=utf-8' });
      const a = document.createElement('a');
      a.href = URL.createObjectURL(blob);
      a.download = pair.id + '_' + hist[0].date + '_' + lastEntry.date + '.csv';
      a.click();
      URL.revokeObjectURL(a.href);
    });
  }

  function sortPairsByCurrentRatio() {
    var selectedPairId = app.pairs[app.selectedIdx] ? app.pairs[app.selectedIdx].id : '';
    // 정렬 비교자(comparePairOrder)는 js/dashboard-core.js — 즐겨찾기 판별 함수를 주입한다.
    app.pairs.sort(function(a, b) { return comparePairOrder(a, b, isPairPinned); });
    if (!selectedPairId) return;
    var nextIdx = app.pairs.findIndex(function(pair) {
      return pair.id === selectedPairId;
    });
    if (nextIdx >= 0) {
      app.selectedIdx = nextIdx;
    }
  }

  function loadPinnedPairIds() {
    try {
      var parsed = JSON.parse(localStorage.getItem(PINNED_PAIRS_STORAGE_KEY) || '[]');
      return new Set(Array.isArray(parsed) ? parsed.filter(function(id) {
        return typeof id === 'string';
      }) : []);
    } catch (e) {
      return new Set();
    }
  }

  function savePinnedPairIds() {
    try {
      localStorage.setItem(PINNED_PAIRS_STORAGE_KEY, JSON.stringify(Array.from(pinnedPairIds)));
    } catch (e) {
      // 저장이 막힌 환경에서는 현재 세션의 정렬만 유지한다.
    }
  }

  function isPairPinned(pair) {
    return !!pair && !pair.isAverage && pinnedPairIds.has(pair.id);
  }

  function togglePinnedPair(idx) {
    var pair = app.pairs[idx];
    if (!pair || pair.isAverage) return;
    if (isPairPinned(pair)) {
      pinnedPairIds.delete(pair.id);
    } else {
      pinnedPairIds.add(pair.id);
    }
    savePinnedPairIds();
    sortPairsByCurrentRatio();
    app.renderCards();
    app.renderTable();
  }

  function renderAll() {
    sortPairsByCurrentRatio();
    app.updateLastUpdatedText();
    app.renderTodayOverview();
    app.renderCards();
    app.renderTable();
    app.renderChart();
    app.renderPriceChart();
    app.renderStats();
  }

  function buildTodaySummary(snapshot) {
    // 계산부(buildTodaySummaryFrom)는 js/dashboard-core.js — pairs·이전 요약을 주입한다.
    return buildTodaySummaryFrom(app.pairs, snapshot, app.todayOverviewData);
  }

  function setSelectedPairById(pairId) {
    const idx = app.pairs.findIndex(function(pair) { return pair.id === pairId; });
    if (idx < 0) return;
    setSelectedIdx(idx, { syncUrl: true, scroll: true });
  }

  // --- 선택/URL 동기화 ---
  function getInitialSelectedIdx() {
    if (!initialCode) return 0;
    const normalized = initialCode.toUpperCase();
    const idx = app.pairs.findIndex(function(pair) {
      if (pair.isAverage) return false;
      const code = resolvePairCode(pair).toUpperCase();
      return code === normalized || pair.id === initialCode;
    });
    return idx >= 0 ? idx : 0;
  }

  function setSelectedIdx(idx, opts) {
    opts = opts || {};
    app.selectedIdx = idx;
    app.renderTodayOverview();
    app.renderCards();
    app.renderChart();
    app.renderPriceChart();
    app.renderStats();
    const selectedPair = app.pairs[app.selectedIdx];
    if (selectedPair && (!selectedPair.history || !selectedPair.history.length)) {
      app.ensureHistory(selectedPair).then(function() {
        if (app.pairs[app.selectedIdx] !== selectedPair) return; // 대기 중 선택 변경
        app.renderCards();
        app.renderChart();
        app.renderPriceChart();
        app.renderStats();
      });
    }
    if (opts.syncUrl) syncSelectedCodeToUrl();
    syncShellStock();
    if (opts.scroll) scrollToRatioChart();
  }

  // Value Compass 에코시스템 바(<vc-shell>)에 선택 지주사를 알린다 → '허브에서 분석 ↗' 칩.
  // 평균 카드·코드 미확정이면 해제(null). vc-shell.js(defer)가 아직 없으면 조용히 건너뛴다
  // (setStock은 <vc-shell> 속성만 바꾸므로 부트 직후 한 번 더 호출해 맞춘다).
  function syncShellStock() {
    const shell = window.VCShell;
    if (!shell || typeof shell.setStock !== 'function') return;
    const pair = app.pairs[app.selectedIdx];
    const code = pair && !pair.isAverage ? resolvePairCode(pair).toUpperCase() : '';
    if (code) shell.setStock(code, pair.holdingName || pair.name || '');
    else shell.setStock(null);
  }

  function syncSelectedCodeToUrl() {
    const pair = app.pairs[app.selectedIdx];
    const url = new URL(location.href);
    const code = pair ? resolvePairCode(pair) : '';
    if (pair && !pair.isAverage && code) {
      url.searchParams.set('code', code);
    } else {
      url.searchParams.delete('code');
    }
    history.replaceState(null, '', url.toString());
  }

  function scrollToRatioChart() {
    const section = document.getElementById('ratioChartSection');
    if (!section) return;
    section.scrollIntoView({ behavior: 'smooth', block: 'start' });
  }

  function resolveSelectionFromQuery() {
    if (!initialCode) return;
    const idx = findPairIndexByCode(initialCode);
    if (idx >= 0) {
      if (idx !== app.selectedIdx) {
        setSelectedIdx(idx);
      }
      requestAnimationFrame(function() {
        scrollToRatioChart();
      });
      return;
    }
    loadHoldingCodes().then(function() {
      const resolvedIdx = findPairIndexByCode(initialCode);
      if (resolvedIdx < 0) return;
      setSelectedIdx(resolvedIdx);
      requestAnimationFrame(function() {
        scrollToRatioChart();
      });
    }).catch(function(err) {
      console.warn('종목 코드 매핑 로드 실패:', err);
    });
  }

  function findPairIndexByCode(code) {
    const normalized = (code || '').trim().toUpperCase();
    if (!normalized) return -1;
    return app.pairs.findIndex(function(pair) {
      if (pair.isAverage) return false;
      return resolvePairCode(pair).toUpperCase() === normalized || pair.id === code;
    });
  }

  function buildHoldingCodeMapFromPairs() {
    const map = {};
    app.pairs.forEach(function(pair) {
      if (pair.holdingTicker) {
        map[pair.id] = pair.holdingTicker.split('.')[0];
      }
    });
    return map;
  }

  function loadHoldingCodes() {
    if (holdingCodePromise) return holdingCodePromise;
    holdingCodePromise = fetch('config.json')
      .then(function(res) {
        if (!res.ok) throw new Error('HTTP ' + res.status);
        return res.json();
      })
      .then(function(config) {
        config.forEach(function(entry) {
          if (!entry.id || !entry.holdingTicker) return;
          app.holdingCodeById[entry.id] = entry.holdingTicker.split('.')[0];
        });
        return app.holdingCodeById;
      });
    return holdingCodePromise;
  }

  function resolvePairCode(pair) {
    if (!pair || pair.isAverage) return '';
    if (pair.holdingTicker) return pair.holdingTicker.split('.')[0];
    return app.holdingCodeById[pair.id] || '';
  }

  function getFilteredHistory(pair) {
    return applyZoomToHistory(filterHistoryByDays(pair.history, app.periodDays), app.ratioZoom);
  }

  // --- 테마 ---
  // head의 vc:theme-boot 블록이 ?theme → 공용 'theme' 키 → prefers-color-scheme 순으로
  // data-theme을 이미 정해 두므로 그 값을 우선한다. 저장소 접근은 막힐 수 있어 try/catch.
  function loadTheme() {
    const current = document.documentElement.dataset.theme;
    if (current === 'dark' || current === 'light') return current;
    const urlTheme = new URLSearchParams(location.search).get('theme');
    if (urlTheme === 'dark' || urlTheme === 'light') return urlTheme;
    let stored = null;
    try {
      stored = localStorage.getItem('theme');
    } catch (e) {
      stored = null; // 저장소 차단(사파리 프라이빗 등) — 기본값으로
    }
    return stored === 'dark' ? 'dark' : 'light';
  }

  function applyTheme(theme, persist) {
    const nextTheme = theme === 'light' ? 'light' : 'dark';
    document.documentElement.dataset.theme = nextTheme;
    if (persist) {
      try {
        localStorage.setItem('theme', nextTheme);
      } catch (e) {
        // 저장이 막힌 환경에서는 현재 페이지에만 적용한다.
      }
    }
    redrawForTheme();
  }

  function redrawForTheme() {
    updateThemeButtons();
    if (hasRendered) {
      app.renderChart();
      app.renderPriceChart();
    }
  }

  // 토글은 공용 셸(VCShell.setTheme — 공용 키 저장·다른 탭 동기화·'vc:themechange' 발행)을
  // 우선 쓰고, 셸이 없으면 기존 로직으로 폴백한다.
  function toggleTheme() {
    const theme = document.documentElement.dataset.theme === 'dark' ? 'dark' : 'light';
    const next = theme === 'dark' ? 'light' : 'dark';
    const shell = window.VCShell;
    if (shell && typeof shell.setTheme === 'function') {
      shell.setTheme(next);
      return;
    }
    applyTheme(next, true);
  }

  function updateThemeButtons() {
    const theme = document.documentElement.dataset.theme || 'light';
    const button = document.getElementById('themeToggle');
    if (!button) return;
    button.setAttribute('aria-label', theme === 'dark' ? '일반 모드로 전환' : '다크 모드로 전환');
    button.title = '테마 전환';
  }

  function bindThemeToggle() {
    const toggle = document.getElementById('themeToggle');
    updateThemeButtons();
    // 셸 토글·다른 탭·허브 postMessage로 테마가 바뀌면 캔버스 차트를 다시 그린다
    // (차트 색은 CSS 변수를 렌더 시점에 읽는다 — getThemeColors).
    document.addEventListener('vc:themechange', redrawForTheme);
    if (!toggle) return;
    toggle.addEventListener('click', toggleTheme);
  }
}

// UMD-lite: Node(node:test) 환경에서만 CommonJS export (구조 계약 테스트용).
// 부트 함수는 DOM/fetch 의존이라 브라우저에서만 실제 동작한다.
if (typeof module !== 'undefined' && module.exports) {
  module.exports = { PINNED_PAIRS_STORAGE_KEY, loadDashboardData, startDashboard };
}
