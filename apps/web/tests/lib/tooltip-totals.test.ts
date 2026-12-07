import { describe, expect, it } from 'vitest';
import { getTooltipTotalLines } from '../../src/lib/components/charts/tooltip-totals';
import { findTemporalDataBounds } from '../../src/lib/components/charts/chart-utils';

function tooltipItem(label: string, y: unknown, dataIndex = 0) {
	return { dataset: { label }, parsed: { y }, dataIndex };
}

describe('chart tooltip totals', () => {
	it('sums the visible series in each metric family in display order', () => {
		expect(
			getTooltipTotalLines([
				tooltipItem('Bytes TCP', 1024),
				tooltipItem('Flows UDP', 2),
				tooltipItem('Packets TCP', 3),
				tooltipItem('Bytes UDP', 2048),
				tooltipItem('Flows TCP', 4)
			])
		).toEqual(['Total Flows: 6', 'Total Packets: 3', 'Total Bytes: 3.0 KB']);
	});

	it('omits families without numeric values while retaining zero totals', () => {
		expect(
			getTooltipTotalLines([
				tooltipItem('Flows TCP', 0),
				tooltipItem('Packets UDP', null),
				tooltipItem('Bytes ICMP', undefined),
				tooltipItem('Bytes Other', Number.NaN)
			])
		).toEqual(['Total Flows: 0']);
		expect(getTooltipTotalLines([])).toEqual([]);
	});

	it('matches the protocol stack and decreases when a series is hidden', () => {
		const items = [
			tooltipItem('Bytes TCP', 67.2 * 1024 ** 4),
			tooltipItem('Bytes UDP', 27.6 * 1024 ** 4),
			tooltipItem('Bytes ICMP', 60.3 * 1024 ** 3),
			tooltipItem('Bytes Other', 11.8 * 1024 ** 4)
		];
		expect(getTooltipTotalLines(items)).toEqual(['Total Bytes: 106.7 TB']);
		// Chart.js omits hidden datasets from the tooltip callback's items.
		const visibleItems = items.filter((item) => item.dataset.label !== 'Bytes UDP');
		expect(getTooltipTotalLines(visibleItems)).toEqual(['Total Bytes: 79.1 TB']);
	});

	it('uses the visible bucket values after leading empty buckets are trimmed', () => {
		const results = [
			{ bucketStart: 100, data: null },
			{ bucketStart: 200, data: { bytesTcp: 2 * 1024 ** 4, bytesUdp: 3 * 1024 ** 4 } }
		];
		const bounds = findTemporalDataBounds(
			results,
			(result) => result.bucketStart,
			(result) => result.data !== null
		);
		const visibleResults = results.filter(
			(result) => bounds && result.bucketStart >= bounds.min && result.bucketStart <= bounds.max
		);
		const visibleBucket = visibleResults[0]?.data;

		expect(visibleBucket).not.toBeNull();
		expect(
			getTooltipTotalLines([
				tooltipItem('Bytes TCP', visibleBucket?.bytesTcp, 0),
				tooltipItem('Bytes UDP', visibleBucket?.bytesUdp, 0)
			])
		).toEqual(['Total Bytes: 5.0 TB']);
	});
});
