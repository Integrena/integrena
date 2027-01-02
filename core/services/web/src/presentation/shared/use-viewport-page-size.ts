import { type RefObject, useEffect, useState } from 'react';

export interface ViewportPageSizeOptions {
  readonly headerHeightPx?: number;
  readonly rowHeightPx?: number;
  readonly footerHeightPx?: number;
  readonly bottomMarginPx?: number;
  readonly minRows?: number;
  readonly maxRows?: number;
  readonly fallbackRows?: number;
}

export function computeViewportPageSize(params: {
  readonly viewportHeight: number;
  readonly containerTop: number;
  readonly headerHeight: number;
  readonly rowHeight: number;
  readonly footerHeight: number;
  readonly bottomMargin: number;
  readonly minRows: number;
  readonly maxRows: number;
}): number {
  const safeRow = Math.max(24, params.rowHeight);
  const available =
    params.viewportHeight -
    params.containerTop -
    params.headerHeight -
    params.footerHeight -
    params.bottomMargin;
  const fitted = Math.floor(available / safeRow);
  return Math.min(params.maxRows, Math.max(params.minRows, fitted));
}

export function useViewportPageSize(
  containerRef: RefObject<HTMLElement | null>,
  options: ViewportPageSizeOptions = {},
): number {
  const {
    headerHeightPx = 38,
    rowHeightPx = 58,
    footerHeightPx = 44,
    bottomMarginPx = 28,
    minRows = 6,
    maxRows = 50,
    fallbackRows = 12,
  } = options;

  const [pageSize, setPageSize] = useState<number>(fallbackRows);

  useEffect(() => {
    if (typeof window === 'undefined') return undefined;

    const measure = (): void => {
      const el = containerRef.current;
      if (!el) return;
      const rect = el.getBoundingClientRect();
      // In JSDOM / detached tests layout rects are 0 — keep deterministic fallback.
      if (rect.width === 0 && rect.height === 0) return;

      const thead = el.querySelector('thead');
      const firstRow = el.querySelector('tbody tr');
      const measuredHeader = thead?.getBoundingClientRect().height || headerHeightPx;
      const measuredRow = firstRow?.getBoundingClientRect().height || rowHeightPx;

      const next = computeViewportPageSize({
        viewportHeight: window.innerHeight,
        containerTop: rect.top,
        headerHeight: measuredHeader,
        rowHeight: measuredRow,
        footerHeight: footerHeightPx,
        bottomMargin: bottomMarginPx,
        minRows,
        maxRows,
      });
      setPageSize((prev) => (prev === next ? prev : next));
    };

    let rafId = window.requestAnimationFrame(measure);
    const onResize = (): void => {
      window.cancelAnimationFrame(rafId);
      rafId = window.requestAnimationFrame(measure);
    };

    window.addEventListener('resize', onResize, { passive: true });
    return () => {
      window.cancelAnimationFrame(rafId);
      window.removeEventListener('resize', onResize);
    };
  }, [containerRef, headerHeightPx, rowHeightPx, footerHeightPx, bottomMarginPx, minRows, maxRows]);

  return pageSize;
}
