// Load: does it meet targets at normal traffic? 100 users.
// Run: make load

import { buildOptions, stage, warnIfQueueNotEmpty } from './lib/config.js';
import { journey } from './lib/journey.js';

export const options = buildOptions({
  executor: 'ramping-vus',
  startVUs: 0,
  stages: [
    stage(2, 100), // ramp up
    stage(5, 100), // hold
    stage(1, 0), // ramp down
  ],
});

export const setup = warnIfQueueNotEmpty;
export default journey;
