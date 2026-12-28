/**
 * Converte in un Error ciò che è stato lanciato da un handler, che può essere qualunque valore
 */
export default function toError(value: unknown): Error {
    return value instanceof Error ? value : new Error(String(value));
}
