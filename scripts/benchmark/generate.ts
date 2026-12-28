import { generateBenchmarkCsv } from './nest/scripts/benchmark-csv.ts';

const directory = new URL('./csv/', import.meta.url);
const inputs = [
  [10_000, 0, 'ordered'],
  [100_000, 0, 'ordered'],
  [100_000, 100_000, 'ordered'],
  [100_000, 0, 'mixed'],
  [1_000_000, 0, 'ordered'],
  [1_000_000, 1_000_000, "ordered"],
  [100_000, 0, 'invalid'],
] as const;

for (const [count, offset, profile] of inputs) {
  console.log(await generateBenchmarkCsv(count, directory, offset, profile));
}
