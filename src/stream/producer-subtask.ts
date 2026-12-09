/** The upstream subtask that produced a stream record. */
export interface ProducerSubtask {
	readonly operatorId: number;
	readonly subtaskIndex: number;
	readonly parallelism: number;
}

// Stored beside the record so the record object that users see is unchanged.
const producerSubtasks = new WeakMap<object, ProducerSubtask>();

export function producerSubtaskOf(record: object): ProducerSubtask | undefined {
	return producerSubtasks.get(record);
}

export function setProducerSubtask(
	record: object,
	producer: ProducerSubtask,
): void {
	producerSubtasks.set(record, producer);
}

/** Carries the producer of a record over to a copy of that record. */
export function copyProducerSubtask(source: object, target: object): void {
	const producer = producerSubtasks.get(source);
	if (producer) producerSubtasks.set(target, producer);
}
