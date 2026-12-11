/** Returns the object it is given, so a subclass adds its fields to that object. */
class ExistingObject {
	constructor(target: object) {
		// biome-ignore lint/correctness/noConstructorReturn: subclasses add private fields to the given record.
		return target;
	}
}

/**
 * The key that a keyed exchange routed a record by. It is a private field of
 * the record: like a non-enumerable property it stays out of spreads, keys,
 * structured clones, and deep equality, but it is much cheaper to add.
 */
class RoutedKeyField extends ExistingObject {
	#key: unknown;

	private constructor(record: object, key: unknown) {
		super(record);
		this.#key = key;
	}

	static add(record: object, key: unknown): void {
		if (#key in record) {
			(record as RoutedKeyField).#key = key;
			return;
		}
		new RoutedKeyField(record, key);
	}

	static has(record: object): boolean {
		return #key in record;
	}

	static get(record: object): unknown {
		return (record as RoutedKeyField).#key;
	}
}

/** Reads the key of a record already tagged by its keyed exchange. */
export function routedKeyRequired(record: object): unknown {
	return RoutedKeyField.get(record);
}

/** Copies a record and attaches the key it was routed by to the copy. */
export function withRoutedKey<R extends object>(
	record: R,
	key: unknown,
	copyRecord = true,
): R {
	const routed = copyRecord ? { ...record } : record;
	RoutedKeyField.add(routed, key);
	return routed;
}

export function hasRoutedKey(record: object): boolean {
	return RoutedKeyField.has(record);
}

/** The key a record was routed by, or undefined when it has none. */
export function routedKeyOf(record: object): unknown {
	return RoutedKeyField.has(record) ? RoutedKeyField.get(record) : undefined;
}

/** Carries the routed key of a record over to a fresh copy of that record. */
export function copyRoutedKey(source: object, target: object): void {
	if (RoutedKeyField.has(source)) {
		RoutedKeyField.add(target, RoutedKeyField.get(source));
	}
}
