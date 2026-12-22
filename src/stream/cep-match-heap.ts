import type { PatternDefinition } from "./cep.js";
import { firstMatchedEventId } from "./cep-match-state.js";
import type { PartialPatternMatch } from "./cep-match-state.js";

/** A heap ordered by the first event, matching Flink's computation queues. */
export function pushPatternMatch<T>(
	heap: PartialPatternMatch<T>[],
	match: PartialPatternMatch<T>,
	definition: PatternDefinition<T>,
): void {
	let index = heap.length;
	heap.push(match);
	while (index > 0) {
		const parent = (index - 1) >>> 1;
		if (compare(heap[parent]!, match, definition) <= 0) break;
		heap[index] = heap[parent]!;
		index = parent;
	}
	heap[index] = match;
}

export function patternMatchHeap<T>(
	matches: readonly PartialPatternMatch<T>[],
	definition: PatternDefinition<T>,
): PartialPatternMatch<T>[] {
	const heap: PartialPatternMatch<T>[] = [];
	for (const match of matches) pushPatternMatch(heap, match, definition);
	return heap;
}

export function popPatternMatch<T>(
	heap: PartialPatternMatch<T>[],
	definition: PatternDefinition<T>,
): PartialPatternMatch<T> | undefined {
	const first = heap[0];
	const last = heap.pop();
	if (heap.length > 0 && last) siftDown(heap, 0, last, definition);
	return first;
}

export function filterPatternMatchHeap<T>(
	heap: readonly PartialPatternMatch<T>[],
	keep: (match: PartialPatternMatch<T>) => boolean,
	definition: PatternDefinition<T>,
): readonly PartialPatternMatch<T>[] {
	const filtered = heap.filter(keep);
	if (filtered.length === heap.length) return heap;
	for (let index = (filtered.length >>> 1) - 1; index >= 0; index -= 1) {
		siftDown(filtered, index, filtered[index]!, definition);
	}
	return filtered;
}

function siftDown<T>(
	heap: PartialPatternMatch<T>[],
	start: number,
	match: PartialPatternMatch<T>,
	definition: PatternDefinition<T>,
): void {
	let index = start;
	const half = heap.length >>> 1;
	while (index < half) {
		let child = index * 2 + 1;
		const right = child + 1;
		if (
			right < heap.length &&
			compare(heap[right]!, heap[child]!, definition) < 0
		)
			child = right;
		if (compare(match, heap[child]!, definition) <= 0) break;
		heap[index] = heap[child]!;
		index = child;
	}
	heap[index] = match;
}

function compare<T>(
	left: PartialPatternMatch<T>,
	right: PartialPatternMatch<T>,
	definition: PatternDefinition<T>,
): number {
	const a = firstMatchedEventId(left, definition)!;
	const b = firstMatchedEventId(right, definition)!;
	return a < b ? -1 : a > b ? 1 : 0;
}
