import { route } from '#routing/router';
import { runStep } from '#engine/step';
import { instagramClient } from '#platform/instagram/client';
import { fakeClient } from '#platform/fake/client';
import { sweep } from '#worker/maintenance/sweep';
import { openWait } from '#waits/wait';
import { enqueue } from '#jobs/enqueue';
import { db } from '#db/connection';

export const worker = { route, runStep, instagramClient, fakeClient, sweep, openWait, enqueue, db };
