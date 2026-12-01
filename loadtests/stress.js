// Stress: where does it break? Steps of 100, 200, 400 and 800 users.
// Run: make stress

import { buildOptions, stage, warnIfQueueNotEmpty } from './lib/config.js';
import { journey } from './lib/journey.js';

export const options = buildOptions({
  executor: 'ramping-vus',
  startVUs: 0,
  stages: [
    stage(1, 100), // step up over 1 min, then hold 2 min
    stage(2, 100),
    stage(1, 200),
    stage(2, 200),
    stage(1, 400),
    stage(2, 400),
    stage(1, 800),
    stage(2, 800),
    stage(1, 0), // ramp down
  ],
});

export const setup = warnIfQueueNotEmpty;
export default journey;
