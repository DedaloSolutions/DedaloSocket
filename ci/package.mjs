/**
 * Prova i pacchetti così come verrebbero pubblicati.
 * Crea gli archivi con npm pack, li estrae in una cartella temporanea e li usa con import, require e typescript.
 * Va eseguito dopo compile o build, in modo da verificare anche il codice offuscato.
 */
import { execFileSync } from 'child_process';
import { createRequire } from 'module';
import path from 'path';
import fs from 'fs';
import os from 'os';

const ROOT = path.resolve(import.meta.dirname, '..');
const SCOPE = '@dedalosolutions';
const PACKAGES = ['socket', 'socket-client'];

// Server, Client Node e Client browser che comunicano tra loro, a prescindere da come vengono importati
const SCENARIO = `
const run = async () => {
    const http = createServer();
    await new Promise((resolve) => http.listen(0, '127.0.0.1', resolve));

    const server = new Server();
    server.listen(http);
    server.on('connection', (uuid, socket) => { socket.on('echo', (data) => data); });

    for(const Client of [NodeClient, BrowserClient]) {
        const client = new Client();
        await client.connect('ws://127.0.0.1:' + http.address().port, { handshake: { token: 1 } });

        while(client.status !== 'open')
            await new Promise((resolve) => setTimeout(resolve, 5));

        // TODO: i messaggi arrivati insieme all'handshake vengono persi
        await new Promise((resolve) => setTimeout(resolve, 100));

        const response = await new Promise((resolve) => client.emit('echo', { value: 'è' }, resolve));

        if(response?.value !== 'è')
            throw new Error('Risposta non valida: ' + response);
    }
};

setTimeout(() => { console.error('Tempo scaduto'); process.exit(1); }, 10000);
run().then(() => process.exit(0), (error) => { console.error(error); process.exit(1); });
`;

const IMPORTS = `
import { createServer } from 'http';
import { Server, Client as NodeClient } from '${SCOPE}/socket';
import { Client as BrowserClient } from '${SCOPE}/socket-client';
`;

const REQUIRES = `
const { createServer } = require('http');
const { Server, Client: NodeClient } = require('${SCOPE}/socket');
const { Client: BrowserClient } = require('${SCOPE}/socket-client');
`;

const TYPES = `
import { Server, Client as NodeClient } from '${SCOPE}/socket';
import { Client as BrowserClient } from '${SCOPE}/socket-client';

// Se le dichiarazioni non venissero trovate le classi sarebbero "any" e questi errori non esisterebbero
// @ts-expect-error
new Server().inexistent();
// @ts-expect-error
new NodeClient().inexistent();
// @ts-expect-error
new BrowserClient().inexistent();
`;

const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'dedalo-socket-'));
let failed = false;

try {
    for(const name of PACKAGES) {
        // Creo l'archivio ed estraggo il suo contenuto in node_modules
        const output = execFileSync('npm', ['pack', '--json', '--silent', '--pack-destination', directory], { cwd: path.join(ROOT, 'packages', name), encoding: 'utf8' });
        const archive = fs.readdirSync(directory).find((file) => file.endsWith('.tgz'));

        if(archive == undefined)
            throw new Error(`Archivio non creato: ${output}`);

        const destination = path.join(directory, 'node_modules', SCOPE, name);
        fs.mkdirSync(destination, { recursive: true });
        execFileSync('tar', ['-xzf', path.join(directory, archive), '-C', destination, '--strip-components', '1']);
        fs.rmSync(path.join(directory, archive));
    }

    fs.writeFileSync(path.join(directory, 'check.mjs'), IMPORTS + SCENARIO);
    fs.writeFileSync(path.join(directory, 'check.cjs'), REQUIRES + SCENARIO);
    fs.writeFileSync(path.join(directory, 'types.mts'), TYPES);
    fs.writeFileSync(path.join(directory, 'types.cts'), TYPES);

    const tsc = createRequire(import.meta.url).resolve('typescript/bin/tsc');
    const checks = {
        'import': ['check.mjs'],
        'require': ['check.cjs'],
        'types': [tsc, '--noEmit', '--strict', '--skipLibCheck', '--module', 'nodenext', 'types.mts', 'types.cts']
    };

    for(const [name, args] of Object.entries(checks)) {
        try {
            execFileSync(process.execPath, args, { cwd: directory, encoding: 'utf8', stdio: 'pipe' });
            console.log(`${name}: ok`);
        } catch (error) {
            failed = true;
            console.error(`${name}: fallito\n${error.stdout}${error.stderr}`);
        }
    }
} finally {
    fs.rmSync(directory, { recursive: true, force: true });
}

process.exit(failed ? 1 : 0);
