import { execSync } from 'child_process';
import path from 'path';
import fs from 'fs';

(
    async () => {
        // Definisco le variabili
        const REPO_URL = 'https://github.com/DedaloSolutions/DedaloWebsocketClient';
        const BUILD_DIR = path.resolve(__dirname, '..', '..', 'dist');
        const COMMIT_MESSAGE = 'Automated deployment';

        try {
            // Log
            console.log('Inizializzo il repository...');

            if(fs.existsSync(BUILD_DIR))
                fs.rmSync(BUILD_DIR, { recursive: true });

            fs.mkdirSync(BUILD_DIR);

            // Log
            console.log('Clono il repository...');

            execSync(`git clone ${REPO_URL} .`, { cwd: BUILD_DIR, stdio: 'ignore' });
            
            // Log
            console.log('Repository inizializzato');


            // Log
            console.log('Compilo il codice...');

            // Compilo il codice
            await execSync('npm run build', { stdio: 'ignore' });

            // Log
            console.log('Codice compilato');


            // Log
            console.log('Copio i file...');

            // Copio i file
            for(const fileName of ['README.md', 'package.json', 'package-lock.json', 'LICENSE.txt'])
                await fs.copyFileSync(path.join(BUILD_DIR, '..', fileName), path.join(BUILD_DIR, fileName));

            // Log
            console.log('File copiati.');


            // Log
            console.log('Pubblico sul repository...');

            execSync('git add .', { cwd: BUILD_DIR, stdio: 'ignore' });
            execSync(`git commit -m "${COMMIT_MESSAGE}"`, { cwd: BUILD_DIR, stdio: 'ignore' });
            execSync(`git push`, { cwd: BUILD_DIR, stdio: 'ignore' });

            // Log
            console.log('Elimino la cartella...');
            fs.rmSync(BUILD_DIR, { recursive: true });

            // Log
            console.log('Pubblicato con successo.');

        } catch (err) {
            console.error(`Pubblicazione fallita: ${err}`);
            process.exit(1);
        }
    }
)();