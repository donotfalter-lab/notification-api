// Smoke: does it work at all? 2 users for 30 seconds.
// Run: make smoke

import { buildOptions, stage, warnIfQueueNotEmpty } from './lib/config.js';
import { journey } from './lib/journey.js';

export const options = buildOptions({
  executor: 'ramping-vus',
  startVUs: 2,
  stages: [stage(0.5, 2)],
  gracefulRampDown: '5s',
});

export const setup = warnIfQueueNotEmpty;
export default journey;
