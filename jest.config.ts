import type { Config } from 'jest';

const config: Config = {
	transform: { '^.+\\.ts?$': `ts-jest` },
	testEnvironment: `node`,
	testRegex: `/ci/tests/.*\\.(test|spec)?\\.(ts|tsx)$`,
	moduleFileExtensions: [ `ts`, `tsx`, `js`, `jsx`, `json`, `node` ],

	collectCoverage: true,
	coverageDirectory: 'coverage',
	collectCoverageFrom: [
		'src/**/*.{ts,tsx}',
		'!src/**/*.d.ts'
	],
	coverageReporters: ['text']
};

export default config;