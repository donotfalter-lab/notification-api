// Soak: any memory leaks or slow drift? 50 users for 30 minutes.
// Run: make soak

import { buildOptions, stage, warnIfQueueNotEmpty } from './lib/config.js';
import { journey } from './lib/journey.js';

export const options = buildOptions({
  executor: 'ramping-vus',
  startVUs: 0,
  stages: [
    stage(1, 50), // ramp up
    stage(30, 50), // hold
    stage(1, 0), // ramp down
  ],
});

export const setup = warnIfQueueNotEmpty;
export default journey;
