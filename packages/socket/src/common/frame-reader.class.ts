import ByteQueue from './byte-queue.class';
import { Frame, decodeFrame } from './frame';

/**
 * Ricompone i frame a partire dai dati di una connessione TCP, che possono contenerne una parte, uno o più di uno
 */
export default class FrameReader {
    private queue: ByteQueue = new ByteQueue();


    /**
     * @param maxPayload La dimensione massima di un messaggio, in byte
     */
    constructor(private readonly maxPayload: number) {}

    /**
     * Aggiunge i dati appena ricevuti
     */
    public push(data: Buffer): void {
        this.queue.push(data);
    }

    /**
     * Estrae il prossimo frame
     * @returns Il frame o null, se non è ancora arrivato per intero
     * @throws ProtocolError se i dati non sono validi; I successivi non sono più leggibili
     */
    public next(): Frame | null {
        const frame = decodeFrame(this.queue.pending, this.maxPayload);

        if(frame !== null)
            this.queue.discard(frame.size);

        return frame;
    }
}
