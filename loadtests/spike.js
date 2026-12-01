// Spike: does it survive a sudden burst and recover? 10 users, 500 for 1 min, back to 10.
// Run: make spike

import { buildOptions, stage, warnIfQueueNotEmpty } from './lib/config.js';
import { journey } from './lib/journey.js';

export const options = buildOptions({
  executor: 'ramping-vus',
  startVUs: 10,
  stages: [
    stage(1, 10), // calm
    stage(1 / 6, 500), // jump within 10s
    stage(1, 500), // hold the spike
    stage(1 / 6, 10), // back down within 10s
    stage(2, 10), // recovery
  ],
});

export const setup = warnIfQueueNotEmpty;
export default journey;
