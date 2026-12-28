import { OPCODE, applyMask, decodeFrame, encodeFrame } from '../../src/common/frame';
import FrameReader from '../../src/common/frame-reader.class';

describe('Scrittura dei frame',
    () => {
        test('Costruisce gli esempi della RFC 6455',
            () => {
                expect(encodeFrame(OPCODE.TEXT, Buffer.from('Hello')).toString('hex')).toBe('810548656c6c6f');
                expect(encodeFrame(OPCODE.PING, Buffer.from('Hello')).toString('hex')).toBe('890548656c6c6f');
                expect(applyMask(Buffer.from('Hello'), Buffer.from('37fa213d', 'hex')).toString('hex')).toBe('7f9f4d5158');
            }
        );

        test.each([
            [0, '00'],
            [125, '7d'],
            [126, '7e007e'],
            [65535, '7effff'],
            [65536, '7f0000000000010000'],
            [70006, '7f0000000000011176']
        ])('Scrive la lunghezza di un payload da %i byte',
            (length, expected) => {
                const frame = encodeFrame(OPCODE.BINARY, Buffer.alloc(length, 1));

                expect(frame.subarray(1, 1 + expected.length / 2).toString('hex')).toBe(expected);
                expect(frame.length).toBe(1 + expected.length / 2 + length);
            }
        );

        test.each([
            [0, '80'],
            [125, 'fd'],
            [126, 'fe007e'],
            [65535, 'feffff'],
            [65536, 'ff0000000000010000']
        ])('Scrive la lunghezza di un payload mascherato da %i byte',
            (length, expected) => {
                const payload = Buffer.alloc(length, 1);
                const frame = encodeFrame(OPCODE.BINARY, payload, true);
                const offset = 1 + expected.length / 2;

                expect(frame.subarray(1, offset).toString('hex')).toBe(expected);
                expect(applyMask(frame.subarray(offset + 4), frame.subarray(offset, offset + 4)).equals(payload)).toBe(true);
            }
        );
    }
);

describe('Lettura dei frame',
    () => {
        test('Legge gli esempi della RFC 6455',
            () => {
                expect(decodeFrame(Buffer.from('810548656c6c6f', 'hex')))
                    .toEqual({ fin: true, opcode: OPCODE.TEXT, masked: false, payload: Buffer.from('Hello'), size: 7 });

                expect(decodeFrame(Buffer.from('818537fa213d7f9f4d5158', 'hex')))
                    .toEqual({ fin: true, opcode: OPCODE.TEXT, masked: true, payload: Buffer.from('Hello'), size: 11 });

                expect(decodeFrame(Buffer.from('010348656c', 'hex')))
                    .toEqual({ fin: false, opcode: OPCODE.TEXT, masked: false, payload: Buffer.from('Hel'), size: 5 });
            }
        );

        test.each([0, 125, 126, 65535, 65536])('Rilegge un payload mascherato da %i byte, ignorando i dati successivi',
            (length) => {
                const payload = Buffer.alloc(length, 'dedalo');
                const encoded = encodeFrame(OPCODE.BINARY, payload, true);
                const frame = decodeFrame(Buffer.concat([encoded, Buffer.from('altro')]));

                expect(frame!.size).toBe(encoded.length);
                expect(frame!.payload.equals(payload)).toBe(true);
            }
        );
    }
);

describe('FrameReader',
    () => {
        const PAYLOADS = [0, 125, 126, 65535, 65536].map((length) => Buffer.alloc(length, 'dedalo'));

        test.each([1, 2, 7, 1000, 100000, 1000000])('Ricompone i frame ricevuti %i byte alla volta',
            (size) => {
                const reader = new FrameReader(65536);
                const data = Buffer.concat(PAYLOADS.map((payload, i) => encodeFrame(OPCODE.BINARY, payload, i % 2 === 0)));
                const payloads: Buffer[] = [];

                for(let i = 0; i < data.length; i += size) {
                    reader.push(data.subarray(i, i + size));

                    for(let frame = reader.next(); frame !== null; frame = reader.next())
                        payloads.push(frame.payload);
                }

                expect(payloads.length).toBe(PAYLOADS.length);
                expect(payloads.every((payload, i) => payload.equals(PAYLOADS[i]))).toBe(true);
            }
        );

        test('Il payload estratto non cambia quando arrivano altri dati',
            () => {
                const reader = new FrameReader(65536);
                reader.push(encodeFrame(OPCODE.BINARY, Buffer.from('primo')));
                const frame = reader.next();
                reader.push(encodeFrame(OPCODE.BINARY, Buffer.from('altro')));

                expect(frame!.payload.toString()).toBe('primo');
            }
        );
    }
);
