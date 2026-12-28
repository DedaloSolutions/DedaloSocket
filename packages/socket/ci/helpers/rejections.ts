/**
 * Raccoglie le promise respinte e non gestite, che fuori dai test terminerebbero il processo
 */
export function trackRejections() {
    const rejections: unknown[] = [];
    const listener = (reason: unknown) => { rejections.push(reason); };

    beforeAll(() => { process.on('unhandledRejection', listener); });
    afterAll(() => { process.off('unhandledRejection', listener); });
    beforeEach(() => { rejections.length = 0; });
    afterEach(
        async () => {
            // Le promise respinte vengono segnalate al termine dei microtask
            await new Promise((resolve) => setTimeout(resolve, 10));
            expect(rejections).toEqual([]);
        }
    );
}
