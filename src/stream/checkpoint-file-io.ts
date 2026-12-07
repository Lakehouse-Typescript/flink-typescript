export async function closeFileHandleQuietly(handle: {
	close(): Promise<void>;
}): Promise<void> {
	try {
		await handle.close();
	} catch {
		// Preserve the write or sync error that triggered cleanup.
	}
}
