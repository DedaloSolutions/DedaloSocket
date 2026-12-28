const INITIAL_CAPACITY = 4 * 1024;      // Dimensione iniziale, in byte
const MAX_IDLE_CAPACITY = 64 * 1024;    // Dimensione oltre la quale la memoria viene liberata quando la coda si svuota

/**
 * Coda di byte: accumula dati di qualunque dimensione e li restituisce nell'ordine di arrivo.
 * I dati sono copiati in un solo buffer, che raddoppia quando è pieno: anche ricevendo un byte alla volta
 * il costo resta proporzionale ai dati e la memoria usata non supera il doppio di quelli in attesa.
 */
export default class ByteQueue {
    private buffer: Buffer = Buffer.alloc(0);
    private start: number = 0;
    private end: number = 0;

    /**
     * I dati in attesa di essere estratti; La vista è valida solo fino alla chiamata successiva
     */
    get pending(): Buffer {
        return this.buffer.subarray(this.start, this.end);
    }

    /**
     * Aggiunge dei dati in fondo alla coda
     */
    public push(data: Buffer): void {
        const length = this.end - this.start;

        if(this.end + data.length > this.buffer.length) {
            // Se lo spazio liberato all'inizio non basta, creo un buffer più grande
            const target = length + data.length > this.buffer.length
                ? Buffer.allocUnsafeSlow(Math.max(INITIAL_CAPACITY, this.buffer.length * 2, length + data.length))
                : this.buffer;

            // Sposto all'inizio i dati ancora in attesa
            this.buffer.copy(target, 0, this.start, this.end);
            this.buffer = target;
            this.start = 0;
            this.end = length;
        }

        data.copy(this.buffer, this.end);
        this.end += data.length;
    }

    /**
     * Elimina dei dati dall'inizio della coda
     * @param length Il numero di byte da eliminare
     */
    public discard(length: number): void {
        this.start += length;

        // Se la coda è vuota riparto dall'inizio del buffer, liberando la memoria se è molta
        if(this.start === this.end) {
            this.start = this.end = 0;

            if(this.buffer.length > MAX_IDLE_CAPACITY)
                this.buffer = Buffer.alloc(0);
        }
    }
}
