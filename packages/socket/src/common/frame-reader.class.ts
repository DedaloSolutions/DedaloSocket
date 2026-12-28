import ByteQueue from './byte-queue.class';
import { Frame, decodeFrame } from './frame';

/**
 * Ricompone i frame a partire dai dati di una connessione TCP, che possono contenerne una parte, uno o più di uno
 */
export default class FrameReader {
    private queue: ByteQueue = new ByteQueue();

    /**
     * Aggiunge i dati appena ricevuti
     */
    public push(data: Buffer): void {
        this.queue.push(data);
    }

    /**
     * Estrae il prossimo frame
     * @returns Il frame o null, se non è ancora arrivato per intero
     */
    public next(): Frame | null {
        const frame = decodeFrame(this.queue.pending);

        if(frame !== null)
            this.queue.discard(frame.size);

        return frame;
    }
}
