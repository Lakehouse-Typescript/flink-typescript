/** The upstream subtask that produced a stream record. */
export interface ProducerSubtask {
	readonly operatorId: number;
	readonly subtaskIndex: number;
	readonly parallelism: number;
}

/** Returns the given record so a subclass can attach a private field. */
class ExistingRecord {
	constructor(record: object) {
		// biome-ignore lint/correctness/noConstructorReturn: the subclass adds a private field to the record.
		return record;
	}
}

/** The field stays out of spreads, clones, and the record's public properties. */
class ProducerSubtaskField extends ExistingRecord {
	#producer: ProducerSubtask;

	private constructor(record: object, producer: ProducerSubtask) {
		super(record);
		this.#producer = producer;
	}

	static get(record: object): ProducerSubtask | undefined {
		return #producer in record
			? (record as ProducerSubtaskField).#producer
			: undefined;
	}

	static set(record: object, producer: ProducerSubtask): void {
		if (#producer in record) {
			(record as ProducerSubtaskField).#producer = producer;
			return;
		}
		new ProducerSubtaskField(record, producer);
	}
}

export function producerSubtaskOf(record: object): ProducerSubtask | undefined {
	return ProducerSubtaskField.get(record);
}

export function setProducerSubtask(
	record: object,
	producer: ProducerSubtask,
): void {
	ProducerSubtaskField.set(record, producer);
}

/** Carries the producer of a record over to a copy of that record. */
export function copyProducerSubtask(source: object, target: object): void {
	const producer = ProducerSubtaskField.get(source);
	if (producer) ProducerSubtaskField.set(target, producer);
}
