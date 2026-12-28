/**
 * Completa la compilazione ESM del pacchetto dal quale viene richiamato.
 * Node.js richiede le estensioni negli import dei moduli ES, ma typescript non le aggiunge.
 */
import path from 'path';
import fs from 'fs';

const ESM_DIR = path.resolve('dist', 'esm');

const addExtensions = (directory) => {
    for(const entry of fs.readdirSync(directory, { withFileTypes: true })) {
        const entryPath = path.join(directory, entry.name);

        if(entry.isDirectory())
            addExtensions(entryPath);
        else if(entry.name.endsWith('.js') || entry.name.endsWith('.d.ts')) {
            const content = fs.readFileSync(entryPath, 'utf8');

            // Aggiungo l'estensione agli import relativi che non ce l'hanno
            fs.writeFileSync(entryPath, content.replace(/(from\s+|import\s+)(['"])(\.{1,2}\/[^'"]+?)(?:\.js)?\2/g, '$1$2$3.js$2'));
        }
    }
};

addExtensions(ESM_DIR);

// Indico a Node.js che i file nella cartella sono moduli ES
fs.writeFileSync(path.join(ESM_DIR, 'package.json'), `${JSON.stringify({ type: 'module' }, null, 2)}\n`);
