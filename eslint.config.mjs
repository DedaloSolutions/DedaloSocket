import js from '@eslint/js';
import globals from 'globals';
import tseslint from 'typescript-eslint';

export default tseslint.config(
    { ignores: ['**/dist/', '**/coverage/', '**/node_modules/'] },

    js.configs.recommended,
    ...tseslint.configs.recommended,

    {
        languageOptions: {
            ecmaVersion: 2022,
            sourceType: 'module',
            globals: { ...globals.node }
        },
        rules: {
            'no-var': 'error',
            'prefer-const': 'error',
            'no-console': 'warn',
            'no-debugger': 'warn',
            // Come eqeqeq, ma ammette "== undefined", usato nel progetto per escludere sia null sia undefined
            'no-restricted-syntax': ['error', {
                selector: 'BinaryExpression[operator=/^(==|!=)$/]:not([right.name="undefined"])',
                message: 'Usare === e !==; == e != sono ammessi solo nel confronto con undefined.'
            }],
            'no-trailing-spaces': 'error',
            'object-shorthand': 'error',
            '@typescript-eslint/no-unused-vars': ['warn', { argsIgnorePattern: '^_' }],
            '@typescript-eslint/no-explicit-any': 'off'
        }
    },

    // Una promise senza gestione degli errori può terminare il processo di chi usa la libreria
    {
        files: ['packages/**/*.ts'],
        languageOptions: { parserOptions: { projectService: true, tsconfigRootDir: import.meta.dirname } },
        rules: { '@typescript-eslint/no-floating-promises': 'error' }
    },

    // Negli esempi e negli script la console è l'unico modo di mostrare qualcosa
    {
        files: ['packages/*/example/**', 'packages/*/ci/**', 'ci/**'],
        rules: { 'no-console': 'off' }
    }
);
