/*
 * Inject this file into the Vite-preview page with the Browser evaluation
 * surface. It does not mock application state or network responses; it only
 * snapshots DOM/resource evidence and exposes deterministic user actions.
 */
(() => {
  const text = (element) => element?.textContent?.replace(/\s+/g, ' ').trim() ?? null
  const visible = (element) => {
    if (!(element instanceof Element)) return false
    const style = getComputedStyle(element)
    const bounds = element.getBoundingClientRect()
    return style.display !== 'none' && style.visibility !== 'hidden' && Number(style.opacity) !== 0 && bounds.width > 0 && bounds.height > 0
  }
  const selectedDataset = () => {
    const label = text(document.querySelector('.dataset-switch [aria-selected="true"] span'))
    return label === '全部交割单' ? 'all' : label === '5%波动以上精选' ? 'curated-5pct' : null
  }
  const drawerCount = () => {
    const match = text(document.querySelector('.drawer-count'))?.match(/([\d,]+)\/([\d,]+)/)
    return match ? { filtered: Number(match[1].replaceAll(',', '')), total: Number(match[2].replaceAll(',', '')) } : null
  }
  const resources = () => performance.getEntriesByType('resource').map((entry) => ({
    url: entry.name,
    initiatorType: entry.initiatorType,
    transferSize: Number(entry.transferSize ?? 0),
    duration: Number(entry.duration ?? 0),
    status: Number.isInteger(entry.responseStatus) && entry.responseStatus > 0 ? entry.responseStatus : null,
  }))
  const selectedRow = () => document.querySelector('.trade-row[aria-current="true"]')
  const drawer = () => document.querySelector('#trade-drawer')
  const picker = () => document.querySelector('.marker-picker')

  const snapshot = (label) => {
    const list = document.querySelector('.trade-list')
    const selected = selectedRow()
    const currentDrawer = drawer()
    const toggle = document.querySelector('.drawer-toggle')
    const currentPicker = picker()
    const chart = document.querySelector('.chart-canvas')
    const chartHeading = text(document.querySelector('.chart-heading'))
    const resourceRows = resources()
    const url = new URL(location.href)
    return {
      label,
      capturedAt: new Date().toISOString(),
      url: url.href,
      dataset: selectedDataset(),
      urlDataset: url.searchParams.get('dataset'),
      urlTradeKey: url.searchParams.get('trade'),
      timeframe: url.searchParams.get('tf'),
      activeTradeKey: selected?.getAttribute('data-trade-key') ?? url.searchParams.get('trade'),
      drawerCount: drawerCount(),
      renderedTradeCount: list ? Number(list.getAttribute('data-rendered-trade-count')) : 0,
      renderedTradeKeys: [...document.querySelectorAll('.trade-row[data-trade-key]')].map((row) => row.getAttribute('data-trade-key')),
      chartReady: Boolean(chart && visible(chart) && chartHeading && (chartHeading.includes('精确K线已载') || chartHeading.includes('全历史导航概览')) && !document.querySelector('.chart-overlay.error')),
      chartHeading,
      chartBounds: chart ? chart.getBoundingClientRect().toJSON() : null,
      loadingState: text(document.querySelector('.trade-data-state.loading')),
      errorState: text(document.querySelector('.trade-data-state.error')),
      drawer: {
        open: currentDrawer?.classList.contains('open') ?? false,
        ariaHidden: currentDrawer?.getAttribute('aria-hidden') ?? null,
        toggleExpanded: toggle?.getAttribute('aria-expanded') ?? null,
        visible: visible(currentDrawer),
        bounds: currentDrawer ? currentDrawer.getBoundingClientRect().toJSON() : null,
        backdropVisible: visible(document.querySelector('.drawer-backdrop')),
        focusInside: Boolean(currentDrawer?.contains(document.activeElement)),
        focusOnToggle: document.activeElement === toggle,
      },
      picker: {
        visible: visible(currentPicker),
        heading: text(currentPicker?.querySelector('.marker-picker-head strong')),
        buttons: [...(currentPicker?.querySelectorAll(':scope > button') ?? [])].map((button) => ({
          text: text(button),
          active: button.classList.contains('active'),
        })),
      },
      viewport: {
        width: innerWidth,
        height: innerHeight,
        documentWidth: document.documentElement.scrollWidth,
        documentHeight: document.documentElement.scrollHeight,
      },
      resources: resourceRows,
      lazyTradeResources: resourceRows.filter((item) => /\/assets\/trades-all\.assessed-[A-Za-z0-9_-]{6,}\.json(?:$|[?#])/.test(item.url)),
      historyV2Resources: resourceRows.filter((item) => /\/data\/history-v2\//.test(item.url)),
      legacyHistoryResources: resourceRows.filter((item) => /\/data\/history\//.test(item.url)),
    }
  }

  const clickButton = (selector, expectedText) => {
    const button = [...document.querySelectorAll(selector)].find((candidate) => text(candidate) === expectedText || text(candidate)?.includes(expectedText))
    if (!(button instanceof HTMLElement)) throw new Error(`button not found: ${expectedText}`)
    button.click()
  }
  const timeframeLabels = { '1m': '1分', '5m': '5分', '15m': '15分', '1h': '1小时', '4h': '4小时', '1d': '1日' }
  const api = {
    snapshot,
    clearResourceTimings() {
      performance.clearResourceTimings()
    },
    clickDataset(dataset) {
      clickButton('.dataset-switch button', dataset === 'all' ? '全部交割单' : '5%波动以上精选')
    },
    clickTimeframe(timeframe) {
      const label = timeframeLabels[timeframe]
      if (!label) throw new Error(`unknown timeframe: ${timeframe}`)
      clickButton('.tf-switcher button', label)
    },
    clickFullHistory() {
      clickButton('.view-toggle', '全历史')
    },
    openDrawer() {
      const toggle = document.querySelector('.drawer-toggle')
      if (toggle?.getAttribute('aria-expanded') !== 'true') toggle?.click()
    },
    closeDrawerWithEscape() {
      window.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }))
    },
    scrollTradeListToEnd() {
      const list = document.querySelector('.trade-list')
      if (!(list instanceof HTMLElement)) throw new Error('trade list not found')
      list.scrollTop = list.scrollHeight
      list.dispatchEvent(new Event('scroll', { bubbles: true }))
    },
    clickLastRenderedTrade() {
      const rows = [...document.querySelectorAll('.trade-row[data-trade-key]')]
      const row = rows.at(-1)
      if (!(row instanceof HTMLElement)) throw new Error('no rendered trade row')
      row.click()
    },
    clickPickerButton(index) {
      const buttons = [...(picker()?.querySelectorAll(':scope > button') ?? [])]
      const button = buttons[index]
      if (!(button instanceof HTMLElement)) throw new Error(`picker button not found: ${index}`)
      button.click()
    },
    clickDrawerBackdrop() {
      const backdrop = document.querySelector('.drawer-backdrop')
      if (!(backdrop instanceof HTMLElement) || !visible(backdrop)) throw new Error('visible drawer backdrop not found')
      backdrop.click()
    },
    waitFor(predicate, timeoutMs = 15_000) {
      if (typeof predicate !== 'function') throw new Error('waitFor requires a page-side predicate')
      const started = performance.now()
      return new Promise((resolve, reject) => {
        const poll = () => {
          try {
            const value = predicate()
            if (value) return resolve(value)
          } catch (error) {
            return reject(error)
          }
          if (performance.now() - started >= timeoutMs) return reject(new Error(`acceptance wait timed out after ${timeoutMs}ms`))
          setTimeout(poll, 50)
        }
        poll()
      })
    },
  }
  Object.defineProperty(window, '__langlangAcceptance', { value: Object.freeze(api), configurable: true })
  return snapshot('probe-installed')
})()
