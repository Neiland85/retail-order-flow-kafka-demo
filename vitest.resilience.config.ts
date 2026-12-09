import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    include: ['test/resilience/**/*.test.ts'],
    testTimeout: 120000,
    hookTimeout: 20000,
  },
});
