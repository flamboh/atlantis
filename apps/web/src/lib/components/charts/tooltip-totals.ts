export type MetricFamily = 'flows' | 'packets' | 'bytes';

export interface TooltipTotalItem {
	dataset: { label?: string };
	parsed: { y: unknown };
}

export function getMetricFamily(label: string): MetricFamily | null {
	const normalized = label.toLowerCase();
	if (normalized.includes('flow')) return 'flows';
	if (normalized.includes('packet')) return 'packets';
	if (normalized.includes('byte')) return 'bytes';
	return null;
}

export function formatMetricValue(value: number, family: MetricFamily): string {
	if (family === 'bytes') {
		if (value >= 1024 ** 5) return `${(value / 1024 ** 5).toFixed(1)} PB`;
		if (value >= 1024 ** 4) return `${(value / 1024 ** 4).toFixed(1)} TB`;
		if (value >= 1024 ** 3) return `${(value / 1024 ** 3).toFixed(1)} GB`;
		if (value >= 1024 ** 2) return `${(value / 1024 ** 2).toFixed(1)} MB`;
		if (value >= 1024) return `${(value / 1024).toFixed(1)} KB`;
		return `${value.toLocaleString()} bytes`;
	}

	return value.toLocaleString();
}

const METRIC_FAMILIES: readonly MetricFamily[] = ['flows', 'packets', 'bytes'];

export function getTooltipTotalLines(items: readonly TooltipTotalItem[]): string[] {
	const totals = new Map<MetricFamily, number>();

	for (const item of items) {
		const family = getMetricFamily(item.dataset.label ?? '');
		const value = item.parsed.y;
		if (!family || typeof value !== 'number' || !Number.isFinite(value)) continue;
		totals.set(family, (totals.get(family) ?? 0) + value);
	}

	return METRIC_FAMILIES.flatMap((family) => {
		const total = totals.get(family);
		if (total === undefined) return [];
		const label = family.charAt(0).toUpperCase() + family.slice(1);
		return [`Total ${label}: ${formatMetricValue(total, family)}`];
	});
}
